//! # Monitors (`DOWN` notifications)
//!
//! A `Watchdog` actor monitors a flaky worker living under a *different* supervisor. Whenever the
//! worker's instance goes down, the watchdog receives a `DownEvent` as a normal message
//! (`ctx.monitor`). A plain `ActorMonitor` (pull style) is shown as well.
//!
//! Run with: `cargo run --example monitor`

use std::time::Duration;

use otp_actor::{
    ActorClient, ActorContext, DownEvent, DownReason, RestartType, StatefulActor,
    StatefulActorBuilder, Supervisor,
};

#[derive(Default)]
struct Worker;

impl StatefulActor for Worker {
    type Message = ();
    type Response = ();
    type Error = String;

    async fn handle(&mut self, _: (), _ctx: &mut ActorContext<Self>) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Default)]
struct Watchdog {
    outages: usize,
}

enum WatchdogMsg {
    Watch(ActorClient<Worker>),
    Down(DownEvent),
    Outages,
}

impl StatefulActor for Watchdog {
    type Message = WatchdogMsg;
    type Response = usize;
    type Error = String;

    async fn handle(
        &mut self,
        msg: WatchdogMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<usize, String> {
        match msg {
            WatchdogMsg::Watch(worker) => {
                // Pushes a `WatchdogMsg::Down` into our mailbox for every outage.
                ctx.monitor(&worker, WatchdogMsg::Down);
            }
            WatchdogMsg::Down(event) => {
                self.outages += 1;
                println!(
                    "  watchdog: '{}' instance {:?} went down: {:?}",
                    event.name, event.instance_id, event.reason
                );
            }
            WatchdogMsg::Outages => {}
        }
        Ok(self.outages)
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = Supervisor::new_root();
    let workers = Supervisor::spawn_child("workers", &root).await?;
    let observers = Supervisor::spawn_child("observers", &root).await?;

    let worker = StatefulActorBuilder::from_default::<Worker>("worker")
        .restart_type(RestartType::Permanent)
        .spawn(&workers)
        .await?;
    let watchdog = StatefulActorBuilder::from_default::<Watchdog>("watchdog")
        .restart_type(RestartType::Permanent)
        .spawn(&observers)
        .await?;
    watchdog.call(WatchdogMsg::Watch(worker.clone())).await?;

    // Pull-style monitor, independent of the watchdog.
    let mut monitor = worker.monitor();

    for round in 1..=2 {
        println!("crash #{round}");
        worker.simulate_crash().await?;
        if let Some(event) = monitor.next_down().await {
            println!("  pull monitor: instance {:?} -> {:?}", event.instance_id, event.reason);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    println!("watchdog saw {} outage(s)", watchdog.call(WatchdogMsg::Outages).await?);

    // A clean stop is a terminal event: the monitor finishes afterwards.
    workers.stop_child("worker").await?;
    let last = monitor.next_down().await.expect("terminal event");
    assert_eq!(last.reason, DownReason::Stopped);
    println!("terminal: {:?}; monitor finished = {}", last.reason, monitor.is_finished());

    root.shutdown().await?;
    Ok(())
}
