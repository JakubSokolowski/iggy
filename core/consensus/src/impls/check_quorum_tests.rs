// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#![expect(
    unused_results,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on"
)]

use super::*;
use crate::ViewChangeReason;
use crate::test_bus::{NoopBus, advance_and_tick};
use crate::vsr_timeout::TimeoutKind;
use iggy_binary_protocol::CommitReplyEntry;
use server_common::sharding::METADATA_GROUP;
use server_common::tracing_capture::{LoggedEvent, logged_events};

const WINDOW_TICKS: u64 = 8;

fn primary(replicas: u8) -> VsrConsensus<NoopBus> {
    let consensus = VsrConsensus::new(
        1,
        0,
        replicas,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.set_normal_heartbeat_ticks(WINDOW_TICKS);
    consensus.set_commit_message_ticks(1);
    consensus.init();
    consensus
}

fn reply(replica: u8, counter: u64) -> CommitReplyEntry {
    test_bus::make_commit_reply(0, replica, counter)
}

#[test]
fn given_two_voters_when_a_leaving_backup_replies_should_keep_the_write_quorum() {
    let consensus = primary(2);
    for _ in 0..3 * WINDOW_TICKS {
        for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                consensus.handle_commit_reply(&CommitReplyEntry {
                    flags: CommitReplyEntry::LEAVING,
                    ..reply(1, timestamp_monotonic)
                });
            }
        }
        assert!(consensus.is_acting_primary());
    }
}

#[test]
fn given_idle_quorums_when_fresh_heartbeats_are_answered_should_retain_the_primary() {
    for replicas in 1..=5 {
        let consensus = primary(replicas);
        for _ in 0..3 * WINDOW_TICKS {
            for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
                if let VsrAction::SendCommit {
                    timestamp_monotonic,
                    ..
                } = action
                {
                    for replica in 1..u8::try_from(consensus.quorum_replication()).unwrap() {
                        consensus.handle_commit_reply(&reply(replica, timestamp_monotonic));
                    }
                }
            }
            assert!(consensus.is_acting_primary(), "{replicas} replicas");
        }
    }
}

/// The verifier's n = 5 stall, P and X acknowledge and S1 to S3 refuse, and
/// its n = 7 form. Four fenced at n = 7 leave a write quorum.
#[test]
fn given_fenced_members_when_they_leave_no_write_quorum_should_step_down() {
    for (replicas, fenced, status) in [
        (5, &[2, 3, 4][..], Status::Recovering),
        (7, &[2, 3, 4, 5, 6][..], Status::Recovering),
        (5, &[3, 4][..], Status::Normal),
        (7, &[3, 4, 5, 6][..], Status::Normal),
    ] {
        assert_eq!(
            leading_after_answers(&primary(replicas), fenced, &[]),
            status,
            "{replicas} replicas, fenced {fenced:?}"
        );
    }
}

/// A primary that voted in a higher view refuses its own acknowledgement,
/// so it counts itself out of the write quorum too.
#[test]
fn given_a_fenced_primary_when_one_of_two_backups_answers_should_step_down() {
    let consensus = primary(3);
    consensus.vote_view.set(consensus.view() + 2);
    assert_eq!(
        leading_after_answers(&consensus, &[], &[2]),
        Status::Recovering
    );
}

#[test]
fn given_duplicate_replies_below_quorum_when_history_is_leased_should_stop_leading() {
    let consensus = primary(5);
    for _ in 0..WINDOW_TICKS {
        consensus.tick_clock().advance();
        for action in consensus.tick_with_history_fence(PlaneKind::Metadata, true) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                for _ in 0..5 {
                    consensus.handle_commit_reply(&reply(1, timestamp_monotonic));
                }
            }
        }
    }
    assert_eq!(consensus.status(), Status::Recovering);
    assert_eq!(
        consensus.view(),
        0,
        "step-down must not replace leased history"
    );
    assert!(
        !consensus
            .timeouts
            .borrow()
            .is_ticking(TimeoutKind::CommitMessage)
    );
    assert!(
        !consensus
            .timeouts
            .borrow()
            .is_ticking(TimeoutKind::CheckQuorum)
    );
}

#[test]
fn given_a_delayed_reply_when_replayed_in_the_next_window_should_not_extend_leadership() {
    let consensus = primary(3);
    let _ = consensus.commit_heartbeat(HeartbeatState::Busy);
    let delayed = reply(1, 1);
    let _ = consensus.commit_heartbeat(HeartbeatState::Busy);
    consensus.handle_commit_reply(&delayed);
    consensus.handle_check_quorum_timeout();
    assert!(
        consensus.is_acting_primary(),
        "a reply need not echo the latest broadcast"
    );
    for _ in 0..WINDOW_TICKS {
        consensus.handle_commit_reply(&delayed);
        advance_and_tick(&consensus, PlaneKind::Metadata);
    }
    assert_eq!(
        consensus.status(),
        Status::Recovering,
        "a previous-window reply cannot count again"
    );
}

/// The `StartView` and the heartbeats of a new primary wait behind its
/// superblock write, so no member can answer before the write lands.
#[test]
fn given_a_pending_superblock_write_when_the_quorum_window_passes_should_lead_one_window_after_it_lands()
 {
    let consensus = primary(3);
    for _ in 0..3 * WINDOW_TICKS {
        consensus.tick_clock().advance();
        consensus.hold_peer_timeouts();
        let _ = consensus.tick(PlaneKind::Metadata);
    }
    assert!(consensus.is_acting_primary());

    for _ in 1..WINDOW_TICKS {
        advance_and_tick(&consensus, PlaneKind::Metadata);
    }
    assert!(consensus.is_acting_primary());
    advance_and_tick(&consensus, PlaneKind::Metadata);

    assert_eq!(consensus.status(), Status::Recovering);
}

/// A quorum that answers shows a primary that its view works, so its next
/// view change waits one period again.
#[test]
fn given_view_changes_in_a_row_when_a_quorum_answers_the_new_primary_should_wait_one_period_again()
{
    const ROW: u32 = 3;
    let consensus = primary(3);
    {
        // The view changes that this primary came through.
        let mut timeouts = consensus.timeouts.borrow_mut();
        for _ in 0..ROW {
            timeouts.start_view_change_status();
        }
        timeouts.stop(TimeoutKind::ViewChangeStatus);
    }
    for _ in 0..WINDOW_TICKS {
        for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                consensus.handle_commit_reply(&reply(1, timestamp_monotonic));
            }
        }
    }
    assert!(consensus.is_acting_primary());

    let _ = consensus.enter_view_change(
        PlaneKind::Metadata,
        1,
        ViewChangeReason::ReceivedStartViewChange,
    );

    let waited = (1..=u64::from(ROW) * TimeoutManager::VIEW_CHANGE_STATUS_TICKS)
        .find(|_| {
            consensus.tick_clock().advance();
            consensus
                .timeouts
                .borrow()
                .fired(TimeoutKind::ViewChangeStatus)
        })
        .expect("the status timeout runs");
    assert_eq!(waited, TimeoutManager::VIEW_CHANGE_STATUS_TICKS);
}

#[test]
fn given_foreign_or_unsent_replies_when_a_window_expires_should_not_count_them() {
    let valid = reply(1, 1);
    let invalid = [
        CommitReplyEntry {
            group: METADATA_GROUP + 1,
            ..valid
        },
        CommitReplyEntry {
            partition_incarnation: 1,
            ..valid
        },
        CommitReplyEntry { view: 1, ..valid },
        CommitReplyEntry {
            replica: 0,
            ..valid
        },
        CommitReplyEntry {
            replica: 3,
            ..valid
        },
        CommitReplyEntry {
            timestamp_monotonic: 0,
            ..valid
        },
        CommitReplyEntry {
            timestamp_monotonic: 2,
            ..valid
        },
    ];
    for header in invalid {
        let consensus = primary(3);
        let _ = consensus.commit_heartbeat(HeartbeatState::Busy);
        consensus.handle_commit_reply(&header);
        for _ in 0..WINDOW_TICKS {
            advance_and_tick(&consensus, PlaneKind::Metadata);
        }
        assert_eq!(consensus.status(), Status::Recovering, "{header:?}");
    }
}

#[test]
fn given_replies_that_stop_after_a_check_when_one_window_passes_should_step_down() {
    let consensus = primary(3);
    let mut last_answered = 0;
    for tick in 1..=WINDOW_TICKS + 1 {
        for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                consensus.handle_commit_reply(&reply(1, timestamp_monotonic));
                last_answered = tick;
            }
        }
    }
    let stepped_down_at = (WINDOW_TICKS + 2..=3 * WINDOW_TICKS)
        .find(|_| {
            crate::test_bus::advance_and_tick(&consensus, PlaneKind::Metadata);
            !consensus.is_acting_primary()
        })
        .expect("the primary steps down");
    assert_eq!(
        stepped_down_at,
        last_answered + WINDOW_TICKS,
        "the quorum holds for one window after the last answered heartbeat"
    );
}

/// At five replicas the write quorum is the primary and two members. Member
/// 1 answers to the end and member 2 stops, so the step-down warning counts
/// the primary and member 1 as responding, and not member 2, whose last
/// answer leaves the window on the very tick of the step-down.
#[test]
fn given_a_quorum_member_that_stops_answering_when_the_primary_steps_down_should_warn_with_the_members_still_answering()
 {
    const STEADY: u8 = 1;
    const STOPPING: u8 = 2;
    const STOPS_AFTER_TICK: u64 = WINDOW_TICKS + 1;
    let consensus = primary(5);
    let mut tick = 0;
    let events = logged_events(|| {
        while consensus.is_acting_primary() && tick < 3 * WINDOW_TICKS {
            tick += 1;
            for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
                if let VsrAction::SendCommit {
                    timestamp_monotonic,
                    ..
                } = action
                {
                    consensus.handle_commit_reply(&reply(STEADY, timestamp_monotonic));
                    if tick <= STOPS_AFTER_TICK {
                        consensus.handle_commit_reply(&reply(STOPPING, timestamp_monotonic));
                    }
                }
            }
        }
    });

    assert_eq!(tick, STOPS_AFTER_TICK + WINDOW_TICKS);
    assert_eq!(
        events
            .into_iter()
            .filter(|event| event.level == tracing::Level::WARN)
            .collect::<Vec<_>>(),
        [LoggedEvent {
            target: "consensus::impls",
            level: tracing::Level::WARN,
            fields: vec![
                (
                    "message",
                    "primary lost heartbeat quorum; relinquishing leadership and probing \
                     the view"
                        .to_owned()
                ),
                ("namespace_raw", METADATA_GROUP.to_string()),
                ("quorum", "3".to_owned()),
                ("replica", "0".to_owned()),
                ("responding", "2".to_owned()),
                ("view", "0".to_owned()),
            ],
        }]
    );
}

/// Answer every heartbeat for three windows from each member but `silent`,
/// flagging those in `fenced`, and return the primary's status.
fn leading_after_answers(
    consensus: &VsrConsensus<NoopBus>,
    fenced: &[u8],
    silent: &[u8],
) -> Status {
    let members = consensus.replica_count();
    for _ in 0..3 * WINDOW_TICKS {
        for action in advance_and_tick(consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                for member in (1..members).filter(|member| !silent.contains(member)) {
                    consensus.handle_commit_reply(&CommitReplyEntry {
                        flags: u8::from(fenced.contains(&member)) * CommitReplyEntry::ACKS_FENCED,
                        ..reply(member, timestamp_monotonic)
                    });
                }
            }
        }
    }
    consensus.status()
}
/// A reply answers a heartbeat of this group only, so replies stamped with
/// another group keep no write quorum alive.
#[test]
fn given_replies_stamped_with_another_group_when_windows_pass_should_step_down() {
    const OTHER_GROUP: u64 = METADATA_GROUP + 1;
    let consensus = primary(3);
    for _ in 0..3 * WINDOW_TICKS {
        for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                for member in 1..consensus.replica_count() {
                    consensus.handle_commit_reply(&CommitReplyEntry {
                        group: OTHER_GROUP,
                        ..reply(member, timestamp_monotonic)
                    });
                }
            }
        }
    }
    assert_eq!(consensus.status(), Status::Recovering);
}

#[test]
fn given_recovering_or_view_change_primary_when_starting_read_barrier_should_refuse() {
    let consensus = primary(3);
    assert!(consensus.can_serve_linearizable_read());

    // After check-quorum step-down, status is Recovering while view is still 0 (primary-by-index).
    consensus.begin_view_probe();
    assert_eq!(consensus.status(), Status::Recovering);
    assert!(consensus.is_primary());
    assert!(!consensus.can_serve_linearizable_read());
    assert!(consensus.start_read_barrier().is_none());

    // Stranded ViewChange where view % 3 == 0 (self is primary candidate) must also refuse.
    let vc = primary(3);
    let _ = vc.enter_view_change(
        PlaneKind::Metadata,
        3,
        ViewChangeReason::NormalHeartbeatTimeout,
    );
    assert_eq!(vc.status(), Status::ViewChange);
    assert!(vc.is_primary());
    assert!(!vc.can_serve_linearizable_read());
    assert!(vc.start_read_barrier().is_none());
}

#[test]
fn given_unapplied_view_start_or_recovery_barrier_when_starting_read_barrier_should_refuse() {
    let consensus = primary(3);
    consensus.restore_commit_state(7, 9);
    consensus.view_start_head.set(9);
    assert!(!consensus.applied_view_start());
    assert!(!consensus.can_serve_linearizable_read());
    assert!(consensus.start_read_barrier().is_none());

    // Even when commit_min == commit_max == 7, an unapplied view_start_head (9) must refuse.
    let c2 = primary(3);
    c2.restore_commit_state(7, 7);
    c2.view_start_head.set(9);
    assert!(!c2.can_serve_linearizable_read());
    assert!(c2.start_read_barrier().is_none());

    // Once commit_min reaches 9, the primary is eligible.
    c2.advance_commit_max(9);
    c2.advance_commit_min(8);
    c2.advance_commit_min(9);
    assert!(c2.can_serve_linearizable_read());
    assert!(c2.start_read_barrier().is_some());
}

#[test]
fn given_sole_voter_when_starting_read_barrier_should_complete_immediately() {
    let consensus = primary(1);
    consensus.restore_commit_state(4, 5);
    let Some(ReadBarrierStart::Immediate {
        view,
        configuration_epoch,
        read_index,
    }) = consensus.start_read_barrier()
    else {
        panic!("single-node cluster must complete read barrier locally");
    };
    assert_eq!(view, 0);
    assert_eq!(configuration_epoch, 0);
    assert_eq!(read_index, 5);
}

#[test]
fn given_multi_voter_read_barrier_when_filtering_replies_should_require_fresh_eligible_quorum() {
    let consensus = primary(5); // quorum_replication == 3 (self + 2 distinct eligible peers)
    consensus.restore_commit_state(2, 3);
    let waker = std::task::Waker::noop();

    // Send an earlier heartbeat so we have an old stamp to replay.
    let VsrAction::SendCommit {
        timestamp_monotonic: old_stamp,
        ..
    } = consensus.commit_heartbeat(HeartbeatState::Busy)
    else {
        panic!("expected SendCommit");
    };

    let Some(ReadBarrierStart::Pending {
        round_id,
        read_index,
        action:
            VsrAction::SendCommit {
                timestamp_monotonic: stamp,
                commit,
                ..
            },
        ..
    }) = consensus.start_read_barrier()
    else {
        panic!("expected pending multi-voter read barrier");
    };
    assert_eq!(read_index, 3);
    assert_eq!(commit, 2, "barrier heartbeat must advertise commit_min");
    assert!(stamp > old_stamp);
    assert_eq!(
        consensus.poll_read_barrier(round_id, waker),
        ReadBarrierPoll::Pending
    );

    // Reject old stamp, wrong view, wrong epoch, fenced, recovering, and duplicate peer replies.
    consensus.handle_commit_reply(&reply(1, old_stamp));
    consensus.handle_commit_reply(&CommitReplyEntry {
        view: 1,
        ..reply(1, stamp)
    });
    consensus.handle_commit_reply(&CommitReplyEntry {
        configuration_epoch: 9,
        ..reply(1, stamp)
    });
    consensus.handle_commit_reply(&CommitReplyEntry {
        flags: CommitReplyEntry::ACKS_FENCED,
        ..reply(1, stamp)
    });
    consensus.handle_commit_reply(&CommitReplyEntry {
        flags: CommitReplyEntry::STORAGE_RECOVERING,
        ..reply(2, stamp)
    });
    assert_eq!(
        consensus.poll_read_barrier(round_id, waker),
        ReadBarrierPoll::Pending
    );

    // One valid peer reply (even duplicated) is still below quorum (2 < 3).
    consensus.handle_commit_reply(&reply(1, stamp));
    consensus.handle_commit_reply(&reply(1, stamp));
    assert_eq!(
        consensus.poll_read_barrier(round_id, waker),
        ReadBarrierPoll::Pending
    );

    // Second distinct valid peer reply completes the 3-of-5 quorum!
    consensus.handle_commit_reply(&reply(2, stamp));
    assert_eq!(
        consensus.poll_read_barrier(round_id, waker),
        ReadBarrierPoll::Confirmed {
            view: 0,
            configuration_epoch: 0,
            read_index: 3,
        }
    );
}

#[test]
fn given_in_flight_read_barrier_when_primary_fences_or_observes_newer_view_should_abort() {
    let waker = std::task::Waker::noop();

    // Case 1: observing a newer view aborts the in-flight barrier.
    let c1 = primary(3);
    let Some(ReadBarrierStart::Pending { round_id: r1, .. }) = c1.start_read_barrier() else {
        panic!("expected pending barrier");
    };
    c1.observe_newer_view(1);
    assert_eq!(c1.poll_read_barrier(r1, waker), ReadBarrierPoll::Aborted);

    // Case 2: self-fencing (`vote_view > view`) aborts the in-flight barrier.
    let c2 = primary(3);
    let Some(ReadBarrierStart::Pending { round_id: r2, .. }) = c2.start_read_barrier() else {
        panic!("expected pending barrier");
    };
    c2.vote_view.set(2);
    assert_eq!(c2.poll_read_barrier(r2, waker), ReadBarrierPoll::Aborted);

    // Case 3: stepping down to Recovering aborts the in-flight barrier.
    let c3 = primary(3);
    let Some(ReadBarrierStart::Pending { round_id: r3, .. }) = c3.start_read_barrier() else {
        panic!("expected pending barrier");
    };
    c3.begin_view_probe();
    assert_eq!(c3.poll_read_barrier(r3, waker), ReadBarrierPoll::Aborted);
}
