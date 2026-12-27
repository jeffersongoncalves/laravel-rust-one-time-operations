use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("operations", |table| {
            table.id();
            table.string("name").index();
            table.string("dispatched").length(10);
            table.timestamp("processed_at").nullable();
        })
        .await
}
