mod common;

use common::{bulk, err, Client, Value};

const MAX: &str = "18446744073709551615";

async fn xadd(c: &mut Client, id: &str) -> Value {
    c.call(&["XADD", "k", id, "f", "v"]).await
}

#[tokio::test]
async fn xadd_after_the_largest_sequence_number_matches_redis() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let top_item =
        err("ERR The ID specified in XADD is equal or smaller than the target stream top item");
    let exhausted =
        err("ERR The stream has exhausted the last possible ID, unable to add more items");

    // `ms-*` stays in its millisecond, which has no sequence number left.
    let top = format!("5-{MAX}");
    assert_eq!(xadd(&mut c, &top).await, bulk(&top));
    assert_eq!(xadd(&mut c, "5-*").await, top_item);

    // `*` with the clock behind the last ID moves to the next millisecond.
    let future = format!("9999999999999-{MAX}");
    assert_eq!(xadd(&mut c, &future).await, bulk(&future));
    assert_eq!(xadd(&mut c, "*").await, bulk("10000000000000-0"));

    // After the largest ID, every XADD is refused, `0-0` with its own error.
    let max = format!("{MAX}-{MAX}");
    assert_eq!(xadd(&mut c, &max).await, bulk(&max));
    assert_eq!(xadd(&mut c, "*").await, exhausted);
    assert_eq!(xadd(&mut c, &format!("{MAX}-*")).await, exhausted);
    assert_eq!(
        xadd(&mut c, "0-0").await,
        err("ERR The ID specified in XADD must be greater than 0-0")
    );
    c.finish().await;
}
