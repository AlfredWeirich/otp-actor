use std::time::Duration;

use otp_actor::testing::{
    DownRecorder, TestSupervisor, TestingError, settle, wait_restarted, wait_running, wait_stopped,
};
use otp_actor::{
    ActorClient, ActorContext, DownEvent, DownReason, Registry, RegistryError, RestartType,
    StatefulActor, StatefulActorBuilder,
};

#[derive(Default)]
struct Echo;

impl StatefulActor for Echo {
    type Message = u32;
    type Response = u32;
    type Error = String;

    async fn handle(&mut self, msg: u32, _ctx: &mut ActorContext<Self>) -> Result<u32, String> {
        Ok(msg)
    }
}

/// Watchdog receiving `DOWN` events of another actor as ordinary messages.
#[derive(Default)]
struct Watchdog {
    downs: Vec<DownEvent>,
}

enum WatchdogMsg {
    Watch(ActorClient<Echo>),
    Down(DownEvent),
    Count,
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
            WatchdogMsg::Watch(target) => {
                ctx.monitor(&target, WatchdogMsg::Down);
                Ok(0)
            }
            WatchdogMsg::Down(event) => {
                self.downs.push(event);
                Ok(self.downs.len())
            }
            WatchdogMsg::Count => Ok(self.downs.len()),
        }
    }
}

const T: Duration = Duration::from_secs(5);

async fn spawn_echo(
    service: &otp_actor::SupervisorHandle,
    name: &str,
) -> ActorClient<Echo> {
    StatefulActorBuilder::from_default::<Echo>(name)
        .restart_type(RestartType::Permanent)
        .spawn(service)
        .await
        .expect("spawn echo")
}

#[tokio::test(start_paused = true)]
async fn monitor_reports_restart_then_terminal_stop() {
    let sup = TestSupervisor::new();
    let service = sup.service("svc").await.unwrap();
    let client = spawn_echo(&service, "echo").await;
    let first = wait_running(&service, "echo", T).await.unwrap();

    let mut monitor = client.monitor();
    client.simulate_crash().await.unwrap();

    let event = monitor.next_down().await.expect("down event");
    assert_eq!(event.name, "echo");
    assert_eq!(event.instance_id, Some(first));
    assert_eq!(event.reason, DownReason::Restarting);
    assert!(!event.reason.is_terminal());

    let _second = wait_restarted(&service, "echo", first, T).await.unwrap();
    service.stop_child("echo").await.unwrap();
    wait_stopped(&service, "echo", T).await.unwrap();

    // The watch channel coalesces fast transitions: the monitor may not have observed the
    // replacement instance before it stopped, so only the reason is deterministic here.
    let event = monitor.next_down().await.expect("terminal event");
    assert_eq!(event.reason, DownReason::Stopped);
    assert!(monitor.is_finished());
    assert!(monitor.next_down().await.is_none());
    sup.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn monitoring_stopped_actor_yields_immediate_terminal_event() {
    let sup = TestSupervisor::new();
    let service = sup.service("svc").await.unwrap();
    let client = spawn_echo(&service, "echo").await;
    service.stop_child("echo").await.unwrap();
    wait_stopped(&service, "echo", T).await.unwrap();

    let mut monitor = client.monitor();
    let event = monitor.next_down().await.expect("event");
    assert_eq!(event.reason, DownReason::Stopped);
    assert_eq!(event.instance_id, None);
    assert!(monitor.next_down().await.is_none());
    sup.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn context_monitor_delivers_down_messages_to_actor() {
    let sup = TestSupervisor::new();
    let service = sup.service("svc").await.unwrap();
    let target = spawn_echo(&service, "target").await;
    let watchdog = StatefulActorBuilder::from_default::<Watchdog>("watchdog")
        .restart_type(RestartType::Permanent)
        .spawn(&service)
        .await
        .unwrap();

    watchdog.call(WatchdogMsg::Watch(target.clone())).await.unwrap();
    let first = wait_running(&service, "target", T).await.unwrap();
    target.simulate_crash().await.unwrap();
    wait_restarted(&service, "target", first, T).await.unwrap();
    settle().await;

    assert_eq!(watchdog.call(WatchdogMsg::Count).await.unwrap(), 1);
    sup.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn down_recorder_counts_restarts() {
    let sup = TestSupervisor::new();
    let service = sup.service("svc").await.unwrap();
    let client = spawn_echo(&service, "echo").await;
    let recorder = DownRecorder::new(&client);

    for expected in 1..=2 {
        let id = wait_running(&service, "echo", T).await.unwrap();
        client.simulate_crash().await.unwrap();
        wait_restarted(&service, "echo", id, T).await.unwrap();
        recorder.wait_for_count(expected, T).await.unwrap();
    }
    assert_eq!(recorder.restarts(), 2);

    // A wait that can never be satisfied reports a descriptive timeout.
    let err = recorder.wait_for_count(10, Duration::from_secs(1)).await;
    assert!(matches!(err, Err(TestingError::Timeout { .. })));
    sup.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn registry_register_whereis_and_errors() {
    let sup = TestSupervisor::new();
    let service = sup.service("svc").await.unwrap();
    let client = spawn_echo(&service, "echo").await;
    let registry = Registry::new();

    registry.register("echo", &client).unwrap();
    assert_eq!(
        registry.register("echo", &client),
        Err(RegistryError::NameTaken("echo".into()))
    );
    assert!(registry.contains("echo"));
    assert_eq!(registry.names(), vec!["echo".to_string()]);
    assert_eq!(registry.len(), 1);

    let found: ActorClient<Echo> = registry.whereis("echo").unwrap();
    assert_eq!(found.call(7).await.unwrap(), 7);

    assert!(matches!(
        registry.whereis::<ActorClient<Watchdog>>("echo"),
        Err(RegistryError::TypeMismatch { .. })
    ));
    assert_eq!(
        registry.whereis::<ActorClient<Echo>>("nope").unwrap_err(),
        RegistryError::NotFound("nope".into())
    );

    assert!(registry.unregister("echo"));
    assert!(!registry.unregister("echo"));
    assert!(registry.is_empty());
    sup.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn registry_survives_restart_and_cleans_up_on_stop() {
    let sup = TestSupervisor::new();
    let service = sup.service("svc").await.unwrap();
    let client = spawn_echo(&service, "echo").await;
    let registry = Registry::new();
    registry.register("echo", &client).unwrap();

    let id = wait_running(&service, "echo", T).await.unwrap();
    client.simulate_crash().await.unwrap();
    wait_restarted(&service, "echo", id, T).await.unwrap();
    settle().await;

    // Restart is transparent: name still registered and callable.
    let found: ActorClient<Echo> = registry.whereis("echo").unwrap();
    assert_eq!(found.call(1).await.unwrap(), 1);

    service.stop_child("echo").await.unwrap();
    wait_stopped(&service, "echo", T).await.unwrap();
    settle().await;
    assert!(!registry.contains("echo"), "terminal stop must auto-unregister");
    sup.shutdown().await.unwrap();
}
