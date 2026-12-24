//! An instance of a workflow is never lost and never stuck: not when its
//! handler fails or panics, not when its worker or the broker goes away.

mod test_helper;
use test_helper::{eventually, in_another_process, TestServer, TestServerBuilder};

use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arbitro_client_tokio::workflow::{
    ResumeContext, StepContext, StepOutcome, StepResult, TimeoutContext, WorkflowBuilder,
};
use arbitro_client_tokio::{Client, ClientError, DiscardPolicy, StreamBuilder};
use bytes::Bytes;

type Step = Result<StepResult, String>;

fn done(context: &[u8]) -> Step {
    Ok(StepResult { context: context.to_vec() })
}

fn parked() -> Result<StepOutcome, String> {
    Ok(StepOutcome::Suspend { state: b"state".to_vec(), timeout_ms: 0 })
}

/// Counts and remembers what handlers were called with.
#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<String>>>);

impl Calls {
    fn add(&self, call: impl Into<String>) -> usize {
        let mut calls = self.0.lock().unwrap();
        calls.push(call.into());
        calls.len()
    }

    fn count(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    fn all(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    async fn reach(&self, count: usize) {
        eventually(&format!("{count} calls"), || self.count() >= count).await;
    }
}

/// Time for something that must not happen to happen.
async fn a_moment() {
    tokio::time::sleep(Duration::from_millis(500)).await;
}

/// `wait` parks; a resume with `event` ends in the step `last`.
fn waits_then_ends(client: &Client, name: &[u8], runs: &Calls, ends: &Calls) -> WorkflowBuilder {
    let (runs, ends) = (runs.clone(), ends.clone());
    client
        .workflow(name)
        .trigger(b"unused")
        .suspend_step(
            b"wait",
            0,
            move |ctx: StepContext| {
                runs.add(ctx.instance_id);
                async { parked() }
            },
            |ctx: ResumeContext| async move { done(&ctx.event) },
        )
        .step(b"last", move |ctx: StepContext| {
            ends.add(String::from_utf8_lossy(&ctx.context));
            async { done(b"") }
        })
}

/// The dead letters of a workflow, each as `(step, error)`.
async fn dead_letters(client: &Client, stream: u32) -> Calls {
    let seen = Calls::default();
    let mut sub = client.queue_subscribe(stream, b"reader", b"").await.unwrap();
    let letters = seen.clone();
    tokio::spawn(async move {
        while let Some(msg) = sub.recv().await {
            let data = msg.data();
            let id = usize::from(u16::from_le_bytes([data[0], data[1]]));
            let step = u16::from_le_bytes([data[2 + id], data[3 + id]]);
            let len = u32::from_le_bytes(data[5 + id..9 + id].try_into().unwrap()) as usize;
            let error = String::from_utf8_lossy(&data[9 + id..9 + id + len]);
            letters.add(format!("{step}: {error}"));
            msg.ack();
        }
    });
    seen
}

// ── Across processes ────────────────────────────────────────────────────────

/// Set where the broker is for the process a test starts itself in.
const BROKER: &str = "ARBITRO_TEST_BROKER";
const PART: &str = "ARBITRO_TEST_PART";

#[tokio::test(flavor = "multi_thread")]
async fn two_processes_never_give_the_same_id() {
    let start = |client: Client| async move {
        let flow = client.workflow(b"ids").trigger(b"unused");
        let handle = flow.step(b"one", |_| async { done(b"") }).start().await.unwrap();
        handle.trigger(&client, b"").await.expect("an id nobody had");
    };
    if let Ok(broker) = std::env::var(BROKER) {
        return start(TestServer::connect_to(&broker).await).await;
    }
    let mut server = TestServerBuilder::new().spawn().await;
    for _ in 0..2 {
        in_another_process("two_processes_never_give_the_same_id", &[(BROKER, &server.addr)]).await;
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parked_instance_is_resumed_by_the_next_process() {
    if let Ok(broker) = std::env::var(BROKER) {
        let client = TestServer::connect_to(&broker).await;
        let (runs, ends) = (Calls::default(), Calls::default());
        let handle = waits_then_ends(&client, b"next", &runs, &ends).start().await.unwrap();
        if std::env::var(PART).unwrap() == "park" {
            handle.trigger_with_id(&client, "order", b"").await.unwrap();
            runs.reach(1).await;
            a_moment().await;
        } else {
            handle.resume(&client, "order", b"paid").await.unwrap();
            ends.reach(1).await;
            assert_eq!(ends.all(), ["paid"]);
            assert_eq!(runs.count(), 0, "it was parked before");
        }
        return client.close();
    }
    let mut server = TestServerBuilder::new().spawn().await;
    for part in ["park", "resume"] {
        let vars = [(BROKER, server.addr.as_str()), (PART, part)];
        in_another_process("a_parked_instance_is_resumed_by_the_next_process", &vars).await;
    }
    server.shutdown().await;
}

// ── Handlers that fail ──────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_resume_is_tried_again() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let (runs, tries, ends) = (Calls::default(), Calls::default(), Calls::default());
    let (run, resume, end) = (runs.clone(), tries.clone(), ends.clone());
    let handle = client
        .workflow(b"resume-fails")
        .trigger(b"unused")
        .suspend_step(
            b"wait",
            0,
            move |_| {
                run.add("run");
                async { parked() }
            },
            move |ctx: ResumeContext| {
                let count = resume.add("resume");
                async move {
                    match count {
                        1 => Err("the bank is down".to_string()),
                        _ => done(&ctx.event),
                    }
                }
            },
        )
        .step(b"last", move |ctx: StepContext| {
            end.add(String::from_utf8_lossy(&ctx.context));
            async { done(b"") }
        })
        .start()
        .await
        .unwrap();

    handle.trigger_with_id(&client, "order", b"").await.unwrap();
    runs.reach(1).await;
    handle.resume(&client, "order", b"paid").await.unwrap();
    ends.reach(1).await;
    assert_eq!(ends.all(), ["paid"]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resume_that_never_works_is_a_dead_letter() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let (runs, tries, undone) = (Calls::default(), Calls::default(), Calls::default());
    let (run, resume, undo) = (runs.clone(), tries.clone(), undone.clone());
    let handle = client
        .workflow(b"resume-dies")
        .trigger(b"unused")
        .max_retries(2)
        .step(b"reserve", |_| async { done(b"reserved") })
        .compensate(b"reserve", move |ctx: StepContext| {
            undo.add(String::from_utf8_lossy(&ctx.context));
            async { done(b"") }
        })
        .suspend_step(
            b"wait",
            0,
            move |_| {
                run.add("run");
                async { parked() }
            },
            move |_: ResumeContext| {
                resume.add("resume");
                async { Err("the bank is gone".to_string()) }
            },
        )
        .start()
        .await
        .unwrap();
    let letters = dead_letters(&client, handle.dlq_stream_id()).await;

    handle.trigger_with_id(&client, "order", b"").await.unwrap();
    runs.reach(1).await;
    handle.resume(&client, "order", b"paid").await.unwrap();
    letters.reach(1).await;
    undone.reach(1).await;
    a_moment().await;
    assert_eq!(letters.all(), ["1: the bank is gone"]);
    assert_eq!(tries.count(), 3);
    assert_eq!(undone.all(), ["reserved"]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panic_counts_as_a_failure() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let tries = Calls::default();
    let run = tries.clone();
    let handle = client
        .workflow(b"panics")
        .trigger(b"unused")
        .max_retries(1)
        .step(b"one", move |ctx: StepContext| {
            run.add(ctx.instance_id.as_str());
            async move {
                assert_ne!(ctx.instance_id, "bad", "a bug of its own");
                done(b"")
            }
        })
        .start()
        .await
        .unwrap();
    let letters = dead_letters(&client, handle.dlq_stream_id()).await;

    handle.trigger_with_id(&client, "bad", b"").await.unwrap();
    letters.reach(1).await;
    assert!(letters.all()[0].contains("a bug of its own"), "{:?}", letters.all());
    handle.trigger_with_id(&client, "good", b"").await.unwrap();
    tries.reach(3).await;
    assert_eq!(tries.all(), ["bad", "bad", "good"]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_context_that_is_too_big_is_a_failure_of_its_step() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let tries = Calls::default();
    let run = tries.clone();
    let handle = client
        .workflow(b"too-big")
        .trigger(b"unused")
        .max_retries(2)
        .max_context_size(1_000)
        .step(b"grows", move |_| {
            run.add("run");
            async { done(&[7; 1_001]) }
        })
        .step(b"never", |_| async { done(b"") })
        .start()
        .await
        .unwrap();
    let letters = dead_letters(&client, handle.dlq_stream_id()).await;

    handle.trigger(&client, b"").await.unwrap();
    letters.reach(1).await;
    assert_eq!(tries.count(), 3);
    // One that comes in too big is told as well.
    handle.trigger(&client, &[7; 1_001]).await.unwrap();
    letters.reach(2).await;
    assert_eq!(tries.count(), 3);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dead_letter_that_is_refused_is_sent_again() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    // Room for one message, and new ones are refused.
    let (name, subject) = (b"_wf_full_dlq", b"_wfdlq.full.>");
    let dlq = StreamBuilder::new(name)
        .filter(subject)
        .max_msgs(1)
        .discard(DiscardPolicy::New)
        .create(&client)
        .await
        .unwrap();
    client.publish_wait(dlq, b"_wfdlq.full.x", Bytes::from_static(b"in the way")).await.unwrap();

    let tries = Calls::default();
    let run = tries.clone();
    let handle = client
        .workflow(b"full")
        .trigger(b"unused")
        .max_retries(0)
        .step(b"fails", move |_| {
            run.add("run");
            async { Err("no".to_string()) }
        })
        .start()
        .await
        .unwrap();
    assert_eq!(handle.dlq_stream_id(), dlq);
    handle.trigger(&client, b"").await.unwrap();
    tries.reach(1).await;
    a_moment().await;
    client.purge_stream(name).await.unwrap();
    let letters = dead_letters(&client, dlq).await;
    letters.reach(1).await;
    assert_eq!(letters.all(), ["0: no"]);
    server.shutdown().await;
}

// ── Compensation ────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn compensations_go_by_the_name_of_their_step_in_reverse() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let undone = Calls::default();
    let undo = |name: &'static str, ms: u64| {
        let undone = undone.clone();
        move |_: StepContext| {
            let undone = undone.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                undone.add(name);
                done(b"")
            }
        }
    };
    let handle = client
        .workflow(b"by-name")
        .trigger(b"unused")
        .max_retries(0)
        .step(b"reserve", |_| async { done(b"") })
        .step(b"charge", |_| async { done(b"") })
        .step(b"notify", |_| async { done(b"") })
        .step(b"ship", |_| async { Err("no trucks".to_string()) })
        // The last one is the slowest: it has to be waited for.
        .compensate(b"charge", undo("charge", 200))
        .compensate(b"reserve", undo("reserve", 0))
        .start()
        .await
        .unwrap();
    handle.trigger(&client, b"").await.unwrap();
    undone.reach(2).await;
    assert_eq!(undone.all(), ["charge", "reserve"]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_compensation_is_tried_again_and_told() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let undone = Calls::default();
    let (first, second) = (undone.clone(), undone.clone());
    let handle = client
        .workflow(b"undo-fails")
        .trigger(b"unused")
        .max_retries(1)
        .step(b"reserve", |_| async { done(b"") })
        .compensate(b"reserve", move |_| {
            first.add("reserve");
            async { done(b"") }
        })
        .step(b"charge", |_| async { done(b"") })
        .compensate(b"charge", move |_| {
            second.add("charge");
            async { Err("no refund".to_string()) }
        })
        .step(b"ship", |_| async { Err("no trucks".to_string()) })
        .start()
        .await
        .unwrap();
    let letters = dead_letters(&client, handle.dlq_stream_id()).await;
    handle.trigger(&client, b"").await.unwrap();
    undone.reach(3).await;
    letters.reach(2).await;
    assert_eq!(undone.all(), ["charge", "charge", "reserve"]);
    // The high bit tells a compensation from its step.
    assert_eq!(letters.all(), ["2: no trucks", "32769: no refund"]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_builder_that_names_no_step_is_refused() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let one = || client.workflow(b"refused").trigger(b"unused").step(b"one", |_| async { done(b"") });

    let typo = one().compensate(b"oen", |_| async { done(b"") }).start().await;
    assert!(matches!(typo, Err(ClientError::InvalidConfig(_))), "{typo:?}");
    let never = one().on_timeout(|_: TimeoutContext| async { done(b"") }).start().await;
    assert!(matches!(never, Err(ClientError::InvalidConfig(_))), "{never:?}");
    server.shutdown().await;
}

// ── Suspend ─────────────────────────────────────────────────────────────────

/// Two steps that wait. The first one gives up after `timeout_ms`.
fn waits_twice(client: &Client, name: &[u8], timeout_ms: u64, calls: &Calls) -> WorkflowBuilder {
    let (runs, wakes, late) = (calls.clone(), calls.clone(), calls.clone());
    let (second, wakes_again) = (calls.clone(), calls.clone());
    client
        .workflow(name)
        .trigger(b"unused")
        .suspend_step(
            b"first",
            timeout_ms,
            move |_| {
                runs.add("park 0");
                async { parked() }
            },
            move |_| {
                wakes.add("resume 0");
                async { done(b"") }
            },
        )
        .on_timeout(move |_| {
            late.add("timeout 0");
            async { done(b"") }
        })
        .suspend_step(
            b"second",
            0,
            move |_| {
                second.add("park 1");
                async { parked() }
            },
            move |_| {
                wakes_again.add("resume 1");
                async { done(b"") }
            },
        )
}

#[tokio::test(flavor = "multi_thread")]
async fn an_old_timeout_does_not_touch_a_later_wait() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let calls = Calls::default();
    let handle = waits_twice(&client, b"old-timeout", 400, &calls).start().await.unwrap();
    handle.trigger_with_id(&client, "order", b"").await.unwrap();
    calls.reach(1).await;
    handle.resume(&client, "order", b"").await.unwrap();
    calls.reach(3).await;
    // The timeout of the first wait comes while the second one lasts.
    tokio::time::sleep(Duration::from_millis(700)).await;
    handle.resume(&client, "order", b"").await.unwrap();
    calls.reach(4).await;
    assert_eq!(calls.all(), ["park 0", "resume 0", "park 1", "resume 1"]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_that_is_over_is_over_for_the_next_worker() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let calls = Calls::default();
    let handle = waits_twice(&client, b"over", 0, &calls).start().await.unwrap();
    handle.trigger_with_id(&client, "order", b"").await.unwrap();
    for so_far in [1, 3] {
        calls.reach(so_far).await;
        handle.resume(&client, "order", b"").await.unwrap();
    }
    calls.reach(4).await;
    a_moment().await;
    drop(handle);

    let after = Calls::default();
    let handle = waits_twice(&client, b"over", 0, &after).start().await.unwrap();
    handle.resume(&client, "order", b"").await.unwrap();
    a_moment().await;
    assert_eq!(after.all(), Vec::<String>::new());
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timeout_outlives_its_worker() {
    let mut server = TestServerBuilder::new().spawn().await;
    let calls = Calls::default();
    let first = server.connect().await;
    let handle = waits_twice(&first, b"outlives", 800, &calls).start().await.unwrap();
    handle.trigger_with_id(&first, "order", b"").await.unwrap();
    calls.reach(1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(handle);
    first.close();

    let second = server.connect().await;
    let _handle = waits_twice(&second, b"outlives", 800, &calls).start().await.unwrap();
    calls.reach(3).await;
    assert_eq!(calls.all(), ["park 0", "timeout 0", "park 1"]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_that_ends_with_nobody_for_it_is_told() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let handle = client
        .workflow(b"nobody")
        .trigger(b"unused")
        .suspend_step(b"wait", 100, |_| async { parked() }, |_| async { done(b"") })
        .start()
        .await
        .unwrap();
    let letters = dead_letters(&client, handle.dlq_stream_id()).await;
    handle.trigger(&client, b"").await.unwrap();
    letters.reach(1).await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_same_instance_is_cancelled_twice() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let (runs, ends) = (Calls::default(), Calls::default());
    let handle = waits_then_ends(&client, b"twice", &runs, &ends).start().await.unwrap();
    // The first one comes too early to find it.
    handle.cancel(&client, "order").await.unwrap();
    a_moment().await;
    handle.trigger_with_id(&client, "order", b"").await.unwrap();
    runs.reach(1).await;
    a_moment().await;
    handle.cancel(&client, "order").await.expect("cancelled again");
    a_moment().await;
    handle.resume(&client, "order", b"").await.unwrap();
    a_moment().await;
    assert_eq!(ends.count(), 0, "it was cancelled");
    server.shutdown().await;
}

// ── Work ────────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn slow_instances_are_handled_together_and_once() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let runs = Calls::default();
    let run = runs.clone();
    let handle = client
        .workflow(b"slow")
        .trigger(b"unused")
        .ack_wait_ms(500)
        .step(b"slow", move |ctx: StepContext| {
            run.add(ctx.instance_id);
            async {
                tokio::time::sleep(Duration::from_millis(150)).await;
                done(b"")
            }
        })
        .start()
        .await
        .unwrap();
    for _ in 0..10 {
        handle.trigger(&client, b"").await.unwrap();
    }
    // One after the other they take 1.5 s, and some would be given again.
    tokio::time::sleep(Duration::from_millis(1_800)).await;
    assert_eq!(runs.count(), 10);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn what_runs_when_a_worker_stops_is_finished_there() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let (starts, ends) = (Calls::default(), Calls::default());
    let start = |client: &Client| {
        let (begin, end) = (starts.clone(), ends.clone());
        let flow = client.workflow(b"stops").trigger(b"unused");
        let flow = flow.step(b"slow", move |_| {
            let end = end.clone();
            begin.add("slow");
            async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                end.add("slow");
                done(b"")
            }
        });
        flow.start()
    };
    let handle = start(&client).await.unwrap();
    handle.trigger(&client, b"").await.unwrap();
    starts.reach(1).await;
    handle.stop();
    let other = server.connect().await;
    let _next = start(&other).await.unwrap();
    ends.reach(1).await;
    a_moment().await;
    assert_eq!((starts.count(), ends.count()), (1, 1));
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_id_can_be_used_again_when_its_instance_is_over() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let ends = Calls::default();
    let end = ends.clone();
    let handle = client
        .workflow(b"again")
        .trigger(b"unused")
        .step(b"one", |_| async { done(b"") })
        .step(b"two", move |_| {
            end.add("two");
            async { done(b"") }
        })
        .start()
        .await
        .unwrap();
    // Past the window of its trigger, still inside the one of its second step.
    let step0 = [&5u16.to_le_bytes()[..], b"order", &[0, 0, 0]].concat();
    for id in ["first", "second"] {
        let (stream, step0) = (handle.task_stream_id(), Bytes::from(step0.clone()));
        let sent = client.publish_wait_with_id(stream, b"_wf.again.step.0", id.as_bytes(), step0);
        sent.await.unwrap();
    }
    ends.reach(2).await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn what_is_finished_does_not_stay_on_the_disk() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let runs = AtomicU32::new(0);
    let runs = Arc::new(runs);
    let run = runs.clone();
    let handle = client
        .workflow(b"tidy")
        .trigger(b"unused")
        .step(b"one", move |_| {
            run.fetch_add(1, SeqCst);
            async { done(b"") }
        })
        .start()
        .await
        .unwrap();
    for _ in 0..50 {
        handle.trigger(&client, b"").await.unwrap();
    }
    eventually("all of them run", || runs.load(SeqCst) == 50).await;
    a_moment().await;
    let left = client.purge_stream(b"_wf_tidy_tasks").await.unwrap();
    assert_eq!(TestServer::parse_id(&left), 0, "messages of finished steps");
    server.shutdown().await;
}
