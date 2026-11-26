mod downgrade;
mod shared;

use self::shared::ClientsDuplexTest;

use catplay_tracing::logger::setup_test_logger;
use catplay_util::ModSeq;
use log::debug;

use crate::{LinkError, LinkEvent, LinkStatus, PacketOrDetect};
use std::time::Duration;

#[cfg(test)]
#[ctor::ctor]
pub fn init_logger() {
    setup_test_logger(true);
}

#[test]
fn test_client_server_negotiation() {
    let mut test = ClientsDuplexTest::new();
    test.sync();

    assert_eq!(test.client.status(), &LinkStatus::Writable);
    assert_eq!(test.server.status(), &LinkStatus::Writable);
}

#[test]
fn host_receives_packet_larger_than_accessory_receive_limit() {
    let mut test = ClientsDuplexTest::new();
    let mut accessory_lsp = LSPPayload::bluetooth();
    accessory_lsp.max_len = 450;
    accessory_lsp.max_outgoing = 2;
    test.client.negotiation = crate::Negotiation::new(accessory_lsp);
    test.sync();

    assert_eq!(test.server.status(), &LinkStatus::Writable);

    // Issue #71: the HU advertises a 450-byte receive limit, then sends a
    // 928-byte authentication packet. Its receive limit must not become ours.
    let payload = vec![0x42; 918];
    let packet = Packet::new_ack(
        test.client.own_seq,
        test.server.own_seq - 1,
        1, // Control session from LSPPayload::bluetooth().
        Some(payload.clone()),
    );
    assert_eq!(packet.size(), 928);
    test.server.read(packet.into());

    assert_eq!(test.server.status(), &LinkStatus::Writable);
    test.sync_server_once();
    assert_eq!(test.server_recv.pop_front(), Some(payload));
    assert_eq!(test.server.local_lsp.max_len, 2048);
    assert_eq!(test.server.peer_lsp.max_len, 450);
    assert_eq!(test.server.local_lsp.max_outgoing, 5);
    assert_eq!(test.server.peer_lsp.max_outgoing, 2);
}

#[test]
fn reconcile_respects_zero_and_one_frame_budgets() {
    let mut test = ClientsDuplexTest::new();
    test.client_queue.lock().unwrap().clear();

    assert!(test.client.reconcile(0));
    assert!(test.client_queue.lock().unwrap().is_empty());

    assert!(test.client.reconcile(1));
    assert!(matches!(
        test.client_queue.lock().unwrap().pop_front(),
        Some(LinkEvent::Write(PacketOrDetect::Detect))
    ));
    assert!(!test.client.reconcile(1));
    assert!(test.client_queue.lock().unwrap().is_empty());
}

#[test]
fn test_next_transmit_sends_detect_while_detecting() {
    let mut test = ClientsDuplexTest::new();
    test.client_queue.lock().unwrap().clear();
    test.clock.advance(Duration::from_secs(1));

    assert_eq!(test.client.status(), &LinkStatus::Detecting);
    assert!(matches!(test.client.next_transmit(), Some(PacketOrDetect::Detect)));

    let queued = test.client_queue.lock().unwrap();
    assert!(queued.is_empty());
}

#[test]
fn test_next_transmit_sends_syn_while_negotiating() {
    let mut test = ClientsDuplexTest::new();
    test.client_queue.lock().unwrap().clear();
    test.client.change_state(LinkStatus::Negotiating);

    let syn = match test.client.next_transmit() {
        Some(PacketOrDetect::Packet(packet)) => packet,
        _ => panic!("expected queued SYN"),
    };

    assert!(syn.header.control.is_syn());
    assert_eq!(
        test.client_queue
            .lock()
            .unwrap()
            .iter()
            .filter(|ev| matches!(ev, LinkEvent::Write(_)))
            .count(),
        0
    );
}

#[test]
fn test_single_csm() {
    let mut test = ClientsDuplexTest::new();
    test.client.csm().enqueue_tx(vec![1, 2, 3, 4]);
    test.server.csm().enqueue_tx(vec![4, 3, 2, 1]);
    test.sync();

    assert_eq!(test.client.status(), &LinkStatus::Writable);
    assert_eq!(test.server.status(), &LinkStatus::Writable);

    assert_eq!(test.client_recv.pop_front(), Some(vec![4, 3, 2, 1]));
    assert_eq!(test.server_recv.pop_front(), Some(vec![1, 2, 3, 4]));
}

#[test]
fn test_long_session() {
    const N: usize = 1024;

    let mut test = ClientsDuplexTest::new();
    test.sync();

    assert_eq!(test.client.status(), &LinkStatus::Writable);
    assert_eq!(test.server.status(), &LinkStatus::Writable);

    for _ in 0..N {
        test.client.csm().enqueue_tx(vec![1, 2, 3, 4]);
        test.server.csm().enqueue_tx(vec![4, 3, 2, 1]);
    }

    test.server.reconcile(usize::MAX);
    test.client.reconcile(usize::MAX);

    assert_eq!(test.client.status(), &LinkStatus::Unwritable);
    assert_eq!(test.server.status(), &LinkStatus::Unwritable);

    for _ in 0..N {
        test.sync();
    }

    assert_eq!(test.client.status(), &LinkStatus::Writable);
    assert_eq!(test.server.status(), &LinkStatus::Writable);

    assert_eq!(test.client_recv.len(), N);
    assert_eq!(test.server_recv.len(), N);
}

#[test]
fn test_server_lost_detect() {
    let mut test = ClientsDuplexTest::new();
    test.client_lose_ops();
    test.sync();

    assert_eq!(test.client.status(), &LinkStatus::Detecting);
    assert_eq!(test.server.status(), &LinkStatus::Detecting);

    test.clock.advance(Duration::from_secs(2));
    test.sync();

    assert_eq!(test.client.status(), &LinkStatus::Writable);
    assert_eq!(test.server.status(), &LinkStatus::Writable);
}

#[test]
fn test_client_lost_detect() {
    let mut test = ClientsDuplexTest::new();
    test.client.reconcile(usize::MAX);
    test.sync_server_once();
    debug!("Stage 1");
    test.sync_client_once();
    debug!("Stage 2");
    test.server_lose_ops();
    debug!("Stage 3");
    test.sync();
    debug!("Stage 4");

    assert_eq!(test.client.status(), &LinkStatus::Detecting);
    assert_eq!(test.server.status(), &LinkStatus::Detecting);

    test.clock.advance(Duration::from_secs(2));
    test.sync();

    assert_eq!(test.client.status(), &LinkStatus::Writable);
    assert_eq!(test.server.status(), &LinkStatus::Writable);
}

#[test]

fn test_client_retransmit_timeout() {
    let mut test = ClientsDuplexTest::new();
    test.sync();

    assert_eq!(test.client.status(), &LinkStatus::Writable);
    assert_eq!(test.server.status(), &LinkStatus::Writable);
    test.client.csm().enqueue_tx(vec![1, 2, 3, 4]);

    for _ in 0..100 {
        test.clock.advance(Duration::from_secs(2));

        test.sync_client_once();
        test.client.reconcile(usize::MAX);
        if let LinkStatus::Error(_) = test.client.status() {
            break;
        }

        test.client_lose_ops();
    }

    assert_eq!(test.client.status(), &LinkStatus::Error(LinkError::RetransmissionsExceeded));
    assert_eq!(test.server.status(), &LinkStatus::Writable);
}

#[test]
fn test_server_retransmit_timeout() {
    let mut test = ClientsDuplexTest::new();
    test.sync();

    assert_eq!(test.client.status(), &LinkStatus::Writable);
    assert_eq!(test.server.status(), &LinkStatus::Writable);
    test.server.csm().enqueue_tx(vec![1, 2, 3, 4]);

    for _ in 0..100 {
        test.clock.advance(Duration::from_secs(2));

        test.sync_server_once();
        test.server.reconcile(usize::MAX);
        if let LinkStatus::Error(_) = test.server.status() {
            break;
        }

        test.server_lose_ops();
    }

    assert_eq!(test.server.status(), &LinkStatus::Error(LinkError::RetransmissionsExceeded));
    assert_eq!(test.client.status(), &LinkStatus::Writable);
}

#[test]
fn reordered_data_is_delivered_once_and_restores_the_send_window() {
    for base in [33u8, 254] {
        let mut test = ClientsDuplexTest::new();
        test.sync();
        test.client.own_seq = ModSeq(base.wrapping_add(1));
        test.client.peer_ack = Some(ModSeq(base));
        test.server.peer_seq = Some(ModSeq(base));
        for byte in 1..=4 {
            test.client.csm().enqueue_tx(vec![byte]);
        }
        let mut packets = Vec::new();
        for _ in 0..4 {
            packets.push(test.client.next_transmit().unwrap());
        }
        // Normal delivery with the second and fourth packets arriving first.
        test.server.read(packets[1].clone());
        test.server.read(packets[3].clone());
        let report = test.server.next_transmit().unwrap();
        let PacketOrDetect::Packet(ref eak) = report else {
            panic!("expected EAK")
        };
        assert!(eak.header.control.is_eak());
        assert_eq!(eak.header.ack, ModSeq(base));
        assert_eq!(eak.payload.as_deref(), Some(&[base.wrapping_add(2), base.wrapping_add(4)][..]));
        test.client.read(report.clone());
        assert_eq!(test.client.status(), &LinkStatus::Recovery);

        for delta in [1u8, 3] {
            let retry = test.client.next_transmit().unwrap();
            let PacketOrDetect::Packet(ref packet) = retry else {
                panic!("expected data")
            };
            assert_eq!(packet.header.seq.0, base.wrapping_add(delta));
            test.server.read(retry);
        }
        test.client.read(report);
        assert!(test.client.next_transmit().is_none());
        test.sync();
        assert_eq!(test.client.status(), &LinkStatus::Writable);
        assert!(test.client.retransmit_map.is_empty());
        assert_eq!(
            test.server_recv.into_iter().collect::<Vec<_>>(),
            vec![vec![1], vec![2], vec![3], vec![4]]
        );
    }
}

#[test]
fn test_next_transmit_retransmits_timed_out_packet() {
    let mut test = ClientsDuplexTest::new();
    test.sync();

    test.client.csm().enqueue_tx(vec![1, 2, 3, 4]);
    test.client.reconcile(usize::MAX);

    let timed_out_seq = *test.client.retransmit_map.keys().next().unwrap();
    test.client_queue.lock().unwrap().clear();
    test.clock.advance(Duration::from_secs(3));

    assert_eq!(test.client.status(), &LinkStatus::Writable);
    let retransmit = match test.client.next_transmit() {
        Some(PacketOrDetect::Packet(packet)) => packet,
        _ => panic!("expected queued retransmission"),
    };

    assert_eq!(retransmit.header.seq.0, timed_out_seq);
    assert_eq!(
        test.client_queue
            .lock()
            .unwrap()
            .iter()
            .filter(|ev| matches!(ev, LinkEvent::Write(_)))
            .count(),
        0
    );
}

// TODO more test scenarios:
// - SYN retransmit
// - packet retransmit

#[test]
fn active_usb_accepts_late_ack_after_retry_counter_saturates() {
    let mut test = ClientsDuplexTest::new();
    test.sync();
    let link = &mut test.server;
    link.set_carplay_usb_active(true);
    link.local_lsp.max_retransmissions = 2;
    link.csm().enqueue_tx(vec![0x40, 0x40, 0, 6, 0x52, 1]);
    let first = link.next_transmit().unwrap();
    for _ in 0..260 {
        test.clock.advance(Duration::from_secs(4));
        assert_eq!(link.next_transmit().unwrap(), first);
        assert!(link.next_transmit().is_none());
    }
    let PacketOrDetect::Packet(packet) = first else { panic!("expected USB data") };
    link.read(crate::Packet::new_ack(link.peer_seq.unwrap(), packet.header.seq, 0, None).into());
    assert!(link.retransmit_map.is_empty());
    assert_eq!(link.status(), &LinkStatus::Writable);
    link.csm().enqueue_tx(vec![1]);
    let Some(PacketOrDetect::Packet(next)) = link.next_transmit() else { panic!("expected next packet") };
    assert_eq!(next.header.seq, packet.header.seq + 1);
}
