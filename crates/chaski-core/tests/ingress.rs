use chaski_core::Broker;

#[tokio::test]
async fn publish_capacity_is_per_broker_and_released_on_drop()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let broker = Broker::open(dir.path())?;
    assert!(broker.try_ingress()?.is_none());
    assert!(broker.limit_ingress(0).is_err());
    broker.limit_ingress(1)?;
    assert!(broker.limit_ingress(2).is_err());
    let slot = broker.try_ingress()?;
    assert!(broker.try_ingress().is_err());
    drop(slot);
    assert!(broker.try_ingress()?.is_some());
    Ok(())
}
