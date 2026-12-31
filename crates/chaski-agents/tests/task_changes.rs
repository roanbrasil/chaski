//! Changes that are interrupted, arrive early or meet unusual data.
#![allow(clippy::unwrap_used)]

use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use chaski_agents::{
    AgentRegistry, NewTask, Permission, ProposedAction, RoutingStrategy, TASKS_STREAM, TaskManager,
    TaskState, agent_stream,
};
use chaski_core::Broker;
use serde_json::json;

struct Setup {
    broker: Arc<Broker>,
    agents: Arc<AgentRegistry>,
    tasks: TaskManager,
    _dir: tempfile::TempDir,
}

impl Setup {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let broker = Broker::open(dir.path()).unwrap();
        let agents = Arc::new(AgentRegistry::new());
        let card = json!({ "agent_id": "worker", "name": "w", "version": "1", "model": "m",
            "capabilities": [{ "name": "work" }], "max_concurrency": 4,
            "heartbeat_ttl_ms": 600_000 });
        agents
            .register(serde_json::from_value(card).unwrap())
            .await
            .unwrap();
        let tasks = TaskManager::open(broker.clone(), agents.clone())
            .await
            .unwrap();
        Self {
            broker,
            agents,
            tasks,
            _dir: dir,
        }
    }

    async fn reopen(&mut self) {
        self.tasks = TaskManager::open(self.broker.clone(), self.agents.clone())
            .await
            .unwrap();
    }

    async fn work(&self) -> NewTask {
        let agent = self
            .agents
            .route_capability("default", "work", None, RoutingStrategy::LeastLoaded)
            .await
            .unwrap();
        NewTask {
            namespace: "default".into(),
            capability: "work".into(),
            assigned_agent_id: Some(agent.agent_id),
            holds_slot: true,
            message_id: Some("m1".into()),
            ..NewTask::default()
        }
    }

    fn slots(&self) -> u32 {
        self.agents.list("default")[0].in_flight
    }

    async fn kinds(&self, stream: &str) -> Vec<String> {
        let mut page = self
            .broker
            .read_events("default", stream, 1, 500)
            .await
            .unwrap_or_default();
        page.sort_by_key(|d| d.sequence);
        page.into_iter()
            .map(|d| d.event.unwrap().event_type)
            .collect()
    }
}

/// Starts `change`, then drops it the way a server drops the request of a client that left.
async fn abandon(tasks: &TaskManager, change: impl Future) {
    {
        let mut change = pin!(change);
        let started = change
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        assert!(matches!(started, Poll::Pending));
    }
    // Changes run one after the other, so this one ends after the abandoned one.
    assert!(tasks.start("missing").await.is_err());
}

#[tokio::test]
async fn an_abandoned_change_still_takes_effect_everywhere() {
    let mut setup = Setup::new().await;
    abandon(&setup.tasks, setup.tasks.submit(setup.work().await)).await;
    let known = setup.tasks.list_tasks("").await;
    assert_eq!((known.len(), setup.slots()), (1, 1));
    let id = known[0].task_id.clone();
    // The client tries again and gets the same task.
    let again = setup.tasks.submit(setup.work().await).await.unwrap();
    assert_eq!((&again.task_id, setup.slots()), (&id, 1));
    assert_eq!(
        setup.kinds(&agent_stream("worker")).await,
        ["chaski.task.assigned"]
    );

    abandon(
        &setup.tasks,
        setup
            .tasks
            .transition(&id, TaskState::Completed, None, None),
    )
    .await;
    assert_eq!(setup.slots(), 0);
    let canceled = setup.tasks.cancel_task(&id, "late").await.unwrap();
    assert_eq!(canceled, [""; 0]);
    let history = ["chaski.task.submitted", "chaski.task.completed"];
    assert_eq!(setup.kinds(TASKS_STREAM).await, history);
    setup.reopen().await;
    let task = setup.tasks.get_task(&id).await.unwrap();
    assert_eq!(task.state, TaskState::Completed);
}

#[tokio::test]
async fn an_agent_may_report_before_the_task_is_marked_as_started() {
    let mut setup = Setup::new().await;
    let done = setup.tasks.submit(setup.work().await).await.unwrap();
    // The same holds for a task that is delivered again after a restart.
    setup.reopen().await;
    let id = &done.task_id;
    setup
        .tasks
        .transition(id, TaskState::Completed, None, None)
        .await
        .unwrap();
    assert_eq!(
        setup.tasks.start(id).await.unwrap().state,
        TaskState::Completed
    );

    // Marking it as started does not answer a question that the agent asked meanwhile.
    let mut asks = setup.work().await;
    asks.message_id = None;
    let asks = setup.tasks.submit(asks).await.unwrap().task_id;
    setup
        .tasks
        .transition(&asks, TaskState::InputRequired, None, None)
        .await
        .unwrap();
    let state = setup.tasks.start(&asks).await.unwrap().state;
    assert_eq!(state, TaskState::InputRequired);
}

#[tokio::test]
async fn an_unreadable_record_leaves_out_only_its_own_task() {
    let mut setup = Setup::new().await;
    let bad = setup
        .tasks
        .submit(setup.work().await)
        .await
        .unwrap()
        .task_id;
    let mut event = setup
        .broker
        .read_events("default", TASKS_STREAM, 1, 1)
        .await
        .unwrap()
        .remove(0)
        .event
        .unwrap();
    let good = NewTask {
        message_id: None,
        ..setup.work().await
    };
    let good = setup.tasks.submit(good).await.unwrap().task_id;
    event.id = "from-a-later-version".into();
    let payload = String::from_utf8(event.payload.to_vec()).unwrap();
    event.payload = payload.replace("SUBMITTED", "PAUSED").into_bytes().into();
    setup
        .broker
        .publish("default", TASKS_STREAM, event)
        .await
        .unwrap();
    setup.reopen().await;
    assert!(setup.tasks.get_task(&bad).await.is_none());
    assert!(setup.tasks.get_task(&good).await.is_some());
}

#[tokio::test]
async fn any_agent_id_can_receive_work() {
    let setup = Setup::new().await;
    let mut streams = Vec::new();
    for agent in ["spiffe://corp/a", "spiffe:%2F%2Fcorp%2Fa", "a\\b"] {
        let work = setup
            .tasks
            .submit_task("default", "work", Some(agent.into()), None, json!({}), 0)
            .await;
        assert_eq!(work.unwrap().state, TaskState::Submitted, "{agent}");
        let stream = agent_stream(agent);
        assert_eq!(setup.kinds(&stream).await.len(), 1, "{stream}");
        assert!(!streams.contains(&stream), "{stream} is shared");
        streams.push(stream);
    }
}

#[tokio::test]
async fn nothing_starts_below_a_canceled_task() {
    let setup = Setup::new().await;
    let parent = setup
        .tasks
        .submit(setup.work().await)
        .await
        .unwrap()
        .task_id;
    setup.tasks.cancel_task(&parent, "stop").await.unwrap();
    let child = NewTask {
        parent_task_id: Some(parent),
        message_id: None,
        ..setup.work().await
    };
    assert_eq!(setup.slots(), 1);
    assert!(setup.tasks.submit(child).await.is_err());
    assert_eq!(setup.slots(), 0);
}

#[tokio::test]
async fn an_approval_allows_one_run_of_the_same_action() {
    let mut setup = Setup::new().await;
    let refund = |agent: &str, amount: u32| ProposedAction {
        namespace: "default".into(),
        agent_id: agent.into(),
        action: "refund".into(),
        args: json!({ "amount": amount, "to": "x" }),
        ..ProposedAction::default()
    };
    let waiting = async |tasks: &TaskManager, agent: &str, amount: u32| match tasks
        .ask_permission(refund(agent, amount))
        .await
        .unwrap()
    {
        Permission::Waiting(approval) => approval.approval_id,
        Permission::Granted(approval) => panic!("granted: {approval:?}"),
    };
    let id = waiting(&setup.tasks, "worker", 5).await;
    // Asking again does not ask the person again, and the agent is not told to run it.
    assert_eq!(waiting(&setup.tasks, "worker", 5).await, id);
    assert_eq!(setup.kinds(&agent_stream("worker")).await, [""; 0]);

    setup
        .tasks
        .resolve_approval(&id, true, "human:ana", None, None)
        .await
        .unwrap();
    let told = ["chaski.task.approved"];
    assert_eq!(setup.kinds(&agent_stream("worker")).await, told);
    // Neither other arguments nor another agent can use it.
    assert_ne!(waiting(&setup.tasks, "worker", 6).await, id);
    assert_ne!(waiting(&setup.tasks, "peer", 5).await, id);

    setup.reopen().await;
    let ask = || setup.tasks.ask_permission(refund("worker", 5));
    let (a, b, c) = tokio::join!(ask(), ask(), ask());
    let granted = [a, b, c]
        .into_iter()
        .filter(|p| matches!(p, Ok(Permission::Granted(_))))
        .count();
    assert_eq!(granted, 1);
    setup.reopen().await;
    assert_ne!(waiting(&setup.tasks, "worker", 5).await, id);
}

#[tokio::test]
async fn a_repeated_approval_signal_does_not_allow_a_second_run() {
    let mut setup = Setup::new().await;
    let refund = || ProposedAction {
        namespace: "default".into(),
        agent_id: "worker".into(),
        action: "refund".into(),
        args: json!({ "amount": 5 }),
        ..ProposedAction::default()
    };
    let Permission::Waiting(first) = setup.tasks.ask_permission(refund()).await.unwrap() else {
        panic!("granted without a decision");
    };
    let id = first.approval_id;
    // A decision about other arguments is refused and leaves the request open.
    let other = setup
        .tasks
        .resolve_approval(&id, true, "human:ana", None, Some("other"));
    assert!(other.await.is_err());
    // The same decision arrives twice at once, and again after a restart.
    let approve = || {
        setup
            .tasks
            .resolve_approval(&id, true, "human:ana", None, None)
    };
    let (a, b) = tokio::join!(approve(), approve());
    let late = a.unwrap().late_decisions.len() + b.unwrap().late_decisions.len();
    assert_eq!(late, 1);
    let told = ["chaski.task.approved"];
    assert_eq!(setup.kinds(&agent_stream("worker")).await, told);
    let run = setup.tasks.ask_permission(refund()).await.unwrap();
    assert!(matches!(run, Permission::Granted(used) if used.approval_id == id));

    for _ in 0..2 {
        setup
            .tasks
            .resolve_approval(&id, true, "human:ana", None, None)
            .await
            .unwrap();
        setup.reopen().await;
    }
    assert_eq!(setup.kinds(&agent_stream("worker")).await, told);
    let again = setup.tasks.ask_permission(refund()).await.unwrap();
    assert!(matches!(again, Permission::Waiting(new) if new.approval_id != id));
}
