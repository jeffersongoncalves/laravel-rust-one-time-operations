use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use laravel::config::Env;
use laravel::model::create;
use laravel::testing::prelude::*;
use laravel_rust_one_time_operations::{
    OneTimeOperationsServiceProvider, Operation, Options, ProcessOperationJob, Record, SYNC,
    Status, process, states,
};

fn app(db: &str, provider: OneTimeOperationsServiceProvider) -> Application {
    Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "testing"),
            ("DB_CONNECTION", "primary"),
            (
                "DATABASE_URL",
                &format!("sqlite://target/operations-{db}.sqlite?mode=rwc"),
            ),
        ]))
        .with_providers(move |providers| {
            providers.add(provider);
        })
        .refresh_database()
        .create()
}

fn push(log: &'static Mutex<Vec<&'static str>>, name: &'static str) -> Operation {
    Operation::new(format!("op_{name}"), move || async move {
        log.lock().unwrap().push(name);
        Ok(())
    })
}

#[tokio::test]
async fn runs_pending_once_in_name_order() -> laravel::Result<()> {
    static RAN: Mutex<Vec<&str>> = Mutex::new(Vec::new());
    static FAIL: AtomicBool = AtomicBool::new(true);
    let failing = Operation::new("op_c", || async {
        if FAIL.load(Ordering::SeqCst) {
            return Err(laravel::Error::msg("boom"));
        }
        RAN.lock().unwrap().push("c");
        Ok(())
    })
    .sync();
    let app = app(
        "order",
        OneTimeOperationsServiceProvider::new()
            .operation(push(&RAN, "b").sync())
            .operation(push(&RAN, "a").sync())
            .operation(failing),
    );
    app.scope(async || {
        assert!(process(&Options::default()).await.is_err());
        assert_eq!(*RAN.lock().unwrap(), ["a", "b"]);

        // c failed inline, so it's still pending; a and b don't run again.
        FAIL.store(false, Ordering::SeqCst);
        assert_eq!(process(&Options::default()).await?, ["op_c"]);
        assert!(process(&Options::default()).await?.is_empty());

        // A named operation runs again.
        let named = Options {
            name: Some("op_a".into()),
            ..Options::default()
        };
        assert_eq!(process(&named).await?, ["op_a"]);
        assert_eq!(*RAN.lock().unwrap(), ["a", "b", "c", "a"]);
        let unknown = Options {
            name: Some("nope".into()),
            ..Options::default()
        };
        assert!(process(&unknown).await.is_err());
        assert_eq!(
            Record::query()
                .filter(Record::dispatched.eq(SYNC))
                .count()
                .await?,
            4
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn async_tags_test_mode_and_states() -> laravel::Result<()> {
    static RAN: Mutex<Vec<&str>> = Mutex::new(Vec::new());
    let app = app(
        "async",
        OneTimeOperationsServiceProvider::new()
            .operation(push(&RAN, "a").tag("deploy").on_queue("slow"))
            .operation(push(&RAN, "b").tag("other").sync()),
    );
    app.scope(async || {
        let test = Options {
            test: true,
            sync: true,
            ..Options::default()
        };
        assert_eq!(process(&test).await?.len(), 2);
        assert_eq!(RAN.lock().unwrap().len(), 2);
        assert!(
            states().await?.iter().all(|s| s.status == Status::Pending),
            "test mode recorded"
        );

        let queue = laravel::queue::fake();
        let tagged = Options {
            tags: vec!["deploy".into()],
            ..Options::default()
        };
        assert_eq!(process(&tagged).await?, ["op_a"]);
        assert_eq!(RAN.lock().unwrap().len(), 2);
        queue.assert_pushed_where::<ProcessOperationJob>(|j| {
            j.name == "op_a" && j.queue() == "slow"
        });

        drop(queue);
        laravel::queue::dispatch_sync(ProcessOperationJob {
            name: "op_a".into(),
        })
        .await?;
        assert_eq!(RAN.lock().unwrap().len(), 3);

        let list = states().await?;
        assert_eq!(list[0].status, Status::Processed);
        assert_eq!(list[0].record.as_ref().unwrap().dispatched, "async");
        assert_eq!(list[1].status, Status::Pending);

        // An operation that ran and is no longer listed is disposed.
        create!(Record {
            name: "zz_gone",
            dispatched: SYNC,
            processed_at: None,
        })
        .await?;
        let list = states().await?;
        assert_eq!(list.len(), 3);
        assert_eq!(
            (list[2].name.as_str(), list[2].status),
            ("zz_gone", Status::Disposed)
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn commands() {
    static RAN: Mutex<Vec<&str>> = Mutex::new(Vec::new());
    let app = app(
        "commands",
        OneTimeOperationsServiceProvider::new().operation(push(&RAN, "a")),
    );
    app.command("operations:show pending")
        .await
        .assert_successful();
    app.command("operations:process --sync")
        .await
        .assert_successful();
    assert_eq!(*RAN.lock().unwrap(), ["a"]);
    app.command("operations:show processed")
        .await
        .assert_successful();
    app.command("operations:process --sync --async")
        .await
        .assert_failed();
}
