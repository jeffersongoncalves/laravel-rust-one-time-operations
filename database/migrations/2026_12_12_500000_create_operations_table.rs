use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("operations", |table| {
            table.id();
            table.string("name").index();
            table.string("dispatched").length(10);
            table.timestamp("processed_at").nullable();
        })
        .await
}
