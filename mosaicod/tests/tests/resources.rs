use mosaicod_db as db;
use tests::{self, actions, common};

// ===========================================================================
// Get server info tests
// ===========================================================================
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_get_server_info(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let info = actions::server_info(&mut client).await.unwrap();

    assert!(!info.version.is_empty());
    assert!(info.semver.is_some(), "semver is missing");
    let config = info.config.expect("config is missing");
    assert!(config.grpc_max_decode_message_size > 0);
    assert!(config.grpc_max_encode_message_size > 0);
    assert!(config.grpc_target_encode_message_size > 0);

    server.shutdown().await;
}
