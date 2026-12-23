//! # Local registry (`register` / `whereis`)
//!
//! Decouples actor producers from consumers: the `billing` actor is registered under a name and
//! looked up by an unrelated task that never received a client handle. The registration survives
//! a crash-restart and is removed automatically once the actor is stopped for good.
//!
//! Run with: `cargo run --example registry`

use std::time::Duration;

use otp_actor::{
    ActorClient, ActorContext, Registry, RegistryError, RestartType, StatefulActor,
    StatefulActorBuilder, Supervisor,
};

#[derive(Default)]
struct Billing {
    invoices: u32,
}

impl StatefulActor for Billing {
    type Message = u32;
    type Response = u32;
    type Error = String;

    async fn handle(&mut self, amount: u32, _ctx: &mut ActorContext<Self>) -> Result<u32, String> {
        self.invoices += 1;
        println!("  billing: invoice #{} for {amount}", self.invoices);
        Ok(self.invoices)
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = Supervisor::new_root();
    let service = Supervisor::spawn_child("services", &root).await?;
    let registry = Registry::new();

    let billing = StatefulActorBuilder::from_default::<Billing>("billing")
        .restart_type(RestartType::Permanent)
        .spawn(&service)
        .await?;
    registry.register("billing", &billing)?;
    println!("registered: {:?}", registry.names());

    // A consumer that only knows the name:
    let consumer = {
        let registry = registry.clone();
        tokio::spawn(async move {
            let client: ActorClient<Billing> = registry.whereis("billing")?;
            client.call(42).await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })
    };
    consumer.await?.map_err(|e| e.to_string())?;

    // Wrong type / unknown name are typed errors, not panics.
    match registry.whereis::<ActorClient<Billing>>("shipping") {
        Err(RegistryError::NotFound(name)) => println!("lookup '{name}' -> not found"),
        other => println!("unexpected: {other:?}"),
    }

    // Crash + restart: the registered name stays valid.
    billing.simulate_crash().await?;
    let again: ActorClient<Billing> = registry.whereis("billing")?;
    println!("after crash, invoice #{}", again.call(7).await?);

    // Stopping for good removes the entry automatically.
    service.stop_child("billing").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    println!("after stop, registered: {:?}", registry.names());

    root.shutdown().await?;
    Ok(())
}
