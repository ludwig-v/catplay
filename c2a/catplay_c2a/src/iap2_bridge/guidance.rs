use std::{
    collections::BTreeMap,
    sync::Arc,
};

use catplay_carplay_rx_gadget::RouteGuidanceProfile;
use catplay_csm::{
    decoder::{CsmPacketBox, CsmPacketId},
    msg::{StartRouteGuidanceUpdates, StopRouteGuidanceUpdates},
};
use catplay_iap2_client::CsmClientHandleRef;
use log::{info, warn};

#[derive(Default)]
pub(super) struct GuidanceBridge {
    pub(super) profile: RouteGuidanceProfile,
    // Keyed by the NAC's component ID. Keep the options requested for each display over phone reconnects.
    active: BTreeMap<u16, StartRouteGuidanceUpdates>,
    phone: Option<(CsmClientHandleRef, RouteGuidanceProfile)>,
}

impl GuidanceBridge {
    pub(super) fn replace_profile(&mut self, profile: RouteGuidanceProfile) {
        if self.profile == profile {
            return;
        }
        self.stop(&[]);
        self.profile = profile;
    }

    pub(super) fn phone_ready(&mut self, handle: CsmClientHandleRef, advertised: RouteGuidanceProfile) {
        self.phone = Some((handle, advertised));
        for (&usb, start) in &self.active {
            self.send_start(usb, start);
        }
    }

    pub(super) fn phone_closed(&mut self, handle: &CsmClientHandleRef) {
        if self
            .phone
            .as_ref()
            .is_some_and(|(current, _)| Arc::ptr_eq(handle, current))
        {
            self.phone = None;
        }
    }

    pub(super) fn start(&mut self, mut request: StartRouteGuidanceUpdates) {
        if !self.profile.updates_enabled() {
            return;
        }
        let targets = self
            .profile
            .targets(&request.route_guidance_display_component_id);
        request.route_guidance_display_component_id.clear(); // send_start assigns the per-display wireless ID
        for usb in targets {
            self.send_start(usb, &request);
            self.active.insert(usb, request.clone());
        }
    }

    fn send_start(&self, usb: u16, request: &StartRouteGuidanceUpdates) {
        let Some((phone, profile)) = &self.phone else { return };
        if !profile.updates_enabled() {
            return;
        }
        let Some(wireless) = profile.wireless_id(usb) else { return };
        let mut start = request.clone();
        start.route_guidance_display_component_id = vec![wireless];
        match phone.send(&start) {
            Ok(()) => info!("Cluster guidance: subscribed USB {usb} as wireless {wireless} (0x5200)"),
            Err(err) => warn!("Cluster guidance: could not start wireless subscription: {err}"),
        }
    }

    pub(super) fn stop(&mut self, requested: &[u16]) {
        let ids = self.profile.targets(requested);
        let mut wireless_ids = Vec::new();
        for usb in ids {
            if self.active.remove(&usb).is_some()
                && let Some((_, profile)) = &self.phone
                && let Some(wireless) = profile.wireless_id(usb)
            {
                wireless_ids.push(wireless);
            }
        }
        if let Some((phone, profile)) = &self.phone
            && !wireless_ids.is_empty()
            && profile.send.contains(&StopRouteGuidanceUpdates::PACKET_ID)
        {
            if let Err(err) = phone.send(&StopRouteGuidanceUpdates {
                route_guidance_display_component_id: wireless_ids,
            }) {
                warn!("Cluster guidance: could not stop wireless subscription: {err}");
            }
        }
    }

    pub(super) fn update(&mut self, sender: &CsmClientHandleRef, packet: CsmPacketBox, car: Option<&CsmClientHandleRef>) {
        let (Some((phone, profile)), Some(car)) = (&self.phone, car) else {
            return;
        };
        if !Arc::ptr_eq(phone, sender) || self.active.is_empty() {
            return;
        }
        let targets: Vec<_> = self.active.keys().copied().collect();
        let Some((code, translated)) = profile.to_head_unit(&packet, &targets) else {
            return;
        };
        if !self.profile.receive.contains(&code) {
            return;
        }
        if let Err(err) = car.send(&translated) {
            warn!("Cluster guidance: USB send failed for 0x{code:04x}: {err}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use catplay_csm::{
        decoder::{AsCsmPacket, CsmFlag, CsmPacketRegistry, CsmUnknownPacket},
        msg::{IdentificationInformation, LaneGuidanceInformation, RouteGuidanceDisplayComponent, RouteGuidanceManeuverInformation, RouteGuidanceState, RouteGuidanceUpdate},
    };
    use catplay_iap2_client::{CsmClientHandle, CsmRemote, CsmSessionResult, CsmSessionStatus};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Peer(Mutex<Vec<Vec<u8>>>);
    impl CsmClientHandle for Peer {
        fn send(&self, p: &dyn AsCsmPacket) -> CsmSessionResult<()> {
            self.0.lock().unwrap().push(
                CsmPacketRegistry::static_registry()
                    .encode(p)
                    .unwrap()
                    .to_vec(),
            );
            Ok(())
        }
        fn disconnect(&self) {}
        fn is_server(&self) -> bool {
            false
        }
        fn is_closed(&self) -> bool {
            false
        }
        fn is_downgrade(&self) -> bool {
            false
        }
        fn is_writable(&self) -> bool {
            true
        }
        fn remote(&self) -> &CsmRemote {
            &CsmRemote::AirPlay
        }
        fn status(&self) -> CsmSessionStatus {
            CsmSessionStatus::Writable
        }
        fn send_all(&self, _: &[CsmPacketBox]) -> CsmSessionResult<()> {
            unreachable!()
        }
        fn send_file_reserve(&self) -> Option<u8> {
            unreachable!()
        }
        fn cancel_reserved_file(&self, _: u8) {
            unreachable!()
        }
        fn cancel_active_file(&self, _: u8) {
            unreachable!()
        }
        fn send_file(&self, _: u8, _: u16, _: &[u8], _: Vec<u8>) {
            unreachable!()
        }
    }
    fn peer() -> (Arc<Peer>, CsmClientHandleRef) {
        let p = Arc::new(Peer::default());
        (p.clone(), p)
    }
    fn wire(p: &dyn AsCsmPacket) -> Vec<u8> {
        CsmPacketRegistry::static_registry()
            .encode(p)
            .unwrap()
            .to_vec()
    }
    fn nac() -> IdentificationInformation {
        IdentificationInformation {
            route_guidance_display_component: vec![RouteGuidanceDisplayComponent {
                identifier: 2,
                name: "Cluster".into(),
                max_guidance_maneuver_storage_capacity: Some(6),
                ..Default::default()
            }],
            messages_sent_by_accessory: IdentificationInformation::pack_ids(&[0x5200, 0x5203]),
            messages_received_from_device: IdentificationInformation::pack_ids(&[0x5201, 0x5202, 0x5204]),
            ..Default::default()
        }
    }
    fn start(ids: &[u16]) -> StartRouteGuidanceUpdates {
        StartRouteGuidanceUpdates {
            route_guidance_display_component_id: ids.to_vec(),
            source_name: CsmFlag::Yes,
            source_supports_route_guidance: CsmFlag::Yes,
            supports_exit_info: CsmFlag::Yes,
            ..Default::default()
        }
    }
    #[test]
    fn suppressed_guidance_keeps_the_identification_and_sends_nothing_during_a_route_burst() {
        let mut profile = RouteGuidanceProfile::from_head_unit(&nac());
        let mut advertised = IdentificationInformation::default();
        profile.advertise(&mut advertised);
        profile.suppress_updates = true;
        let mut suppressed = IdentificationInformation::default();
        profile.advertise(&mut suppressed);
        assert_eq!(wire(&advertised), wire(&suppressed));

        let mut bridge = GuidanceBridge::default();
        bridge.replace_profile(profile.clone());
        bridge.start(start(&[]));
        let (car, usb) = peer();
        for _ in 0..2 {
            let (peer, phone) = peer();
            bridge.phone_ready(phone.clone(), profile.clone());
            for index in 0..96 {
                bridge.start(start(&[2]));
                let packets: [CsmPacketBox; 3] = [
                    RouteGuidanceUpdate::default().into(),
                    RouteGuidanceManeuverInformation {
                        route_guidance_display_component_id: 3,
                        index,
                        ..Default::default()
                    }.into(),
                    LaneGuidanceInformation {
                        route_guidance_display_component_id: 3,
                        lane_guidance_index: index,
                        ..Default::default()
                    }.into(),
                ];
                for packet in packets {
                    bridge.update(&phone, packet, Some(&usb));
                }
            }
            bridge.stop(&[]);
            bridge.phone_closed(&phone);
            assert!(peer.0.lock().unwrap().is_empty());
        }
        assert!(car.0.lock().unwrap().is_empty());
    }

    #[test]
    fn nac_subscription_before_phone_replays_and_all_three_responses_keep_their_payload() {
        let profile = RouteGuidanceProfile::from_head_unit(&nac());
        let mut bridge = GuidanceBridge::default();
        bridge.replace_profile(profile.clone());
        bridge.start(start(&[2]));
        let (first, phone) = peer();
        let (car, usb) = peer();
        bridge.phone_ready(phone.clone(), profile.clone());
        assert_eq!(*first.0.lock().unwrap(), [wire(&start(&[3]))]);
        let update = RouteGuidanceUpdate {
            route_guidance_state: Some(RouteGuidanceState::RouteSetARouteIsSet),
            ..Default::default()
        };
        bridge.update(&phone, update.clone().into(), Some(&usb));
        let maneuver = RouteGuidanceManeuverInformation {
            route_guidance_display_component_id: 3,
            index: 9,
            maneuver_description: Some("Next turn".into()),
            ..Default::default()
        };
        bridge.update(&phone, maneuver.clone().into(), Some(&usb));
        let lane = LaneGuidanceInformation {
            route_guidance_display_component_id: 3,
            lane_guidance_index: 7,
            ..Default::default()
        };
        bridge.update(&phone, lane.clone().into(), Some(&usb));
        assert_eq!(
            *car.0.lock().unwrap(),
            [
                wire(&update),
                wire(&RouteGuidanceManeuverInformation {
                    route_guidance_display_component_id: 2,
                    ..maneuver
                }),
                wire(&LaneGuidanceInformation {
                    route_guidance_display_component_id: 2,
                    ..lane
                })
            ]
        );
        let (next, phone2) = peer();
        bridge.phone_ready(phone2.clone(), profile);
        bridge.phone_closed(&phone);
        bridge.update(&phone, update.clone().into(), Some(&usb));
        bridge.stop(&[]);
        bridge.update(&phone2, update.into(), Some(&usb));
        assert_eq!(car.0.lock().unwrap().len(), 3);
        assert_eq!(
            *next.0.lock().unwrap(),
            [
                wire(&start(&[3])),
                wire(&StopRouteGuidanceUpdates {
                    route_guidance_display_component_id: vec![3]
                })
            ]
        );
    }
    #[test]
    fn wireless_guidance_preserves_compact_indexes_extensions_and_field_order_on_usb() {
        let profile = RouteGuidanceProfile::from_head_unit(&nac());
        let mut bridge = GuidanceBridge::default();
        bridge.replace_profile(profile.clone());
        bridge.start(start(&[2]));
        let (_, phone) = peer();
        let (car, usb) = peer();
        bridge.phone_ready(phone.clone(), profile.clone());
        let registry = CsmPacketRegistry::static_registry();
        let raw_wire = |code, payload| wire(&CsmPacketBox::from(CsmUnknownPacket(code, payload)));
        let compact = raw_wire(0x5201, vec![0, 5, 0, 13, 7]);
        let typed = registry.decode(&compact).unwrap();
        assert_eq!(typed.cast::<RouteGuidanceUpdate>().unwrap()
            .route_guidance_maneuver_current_list.as_ref().unwrap().as_slice(), &[0]);
        let mut expected = Vec::new();
        for code in [0x5201, 0x5202, 0x5204] {
            // Interleave an unregistered field, the display ID, and the original index encoding.
            let mut payload = vec![0, 7, 0x7e, 0xed, 0, 255, 1, 0, 6, 0, 0, 0, 3];
            if code == 0x5201 {
                payload.extend([0, 5, 0, 13, 7]);
            } else {
                payload.extend([0, 6, 0, 1, 0, 7]);
            }
            let input = raw_wire(code, payload.clone());
            let packet = registry.decode_preserving(&input, |id| profile.receive.contains(&id)).unwrap();
            bridge.update(&phone, packet, Some(&usb));
            payload[12] = 2;
            expected.push(raw_wire(code, payload));
        }
        for fields in [vec![0, 5, 0, 13, 7], vec![0, 8, 0, 13, 0, 7, 0, 8]] {
            let input = raw_wire(0x5201, fields);
            let packet = registry.decode_preserving(&input, |id| profile.receive.contains(&id)).unwrap();
            bridge.update(&phone, packet, Some(&usb));
            expected.push(input);
        }
        assert_eq!(*car.0.lock().unwrap(), expected);
    }

    #[test]
    fn raw_guidance_respects_subscriptions_and_rejects_invalid_destinations() {
        let mut id = nac();
        id.route_guidance_display_component.push(RouteGuidanceDisplayComponent { identifier: 9, ..Default::default() });
        let profile = RouteGuidanceProfile::from_head_unit(&id);
        let translate = |code: u16, payload: &[u8], active: &[u16]| {
            let packet = CsmUnknownPacket(code, payload.to_vec()).into();
            let (_, result) = profile.to_head_unit(&packet, active)?;
            Some(result.cast::<CsmUnknownPacket>().unwrap().payload().clone())
        };
        let fields = [0, 5, 0, 13, 7];
        let for_cluster = [0, 6, 0, 0, 0, 2];
        assert_eq!(translate(0x5201, &fields, &[2]), Some([&fields[..], &for_cluster].concat()));
        assert_eq!(translate(0x5201, &fields, &[2, 9]), Some(fields.to_vec()));
        assert_eq!(translate(0x5201, &[0, 5, 0, 0, 3, 0, 5, 0, 0, 9], &[2]), Some(vec![0, 5, 0, 0, 2]));
        for (code, bad) in [
            (0x5201, &[0, 5, 0, 0, 9][..]), (0x5202, &fields[..]), (0x5204, &[0, 4, 0, 0]),
            (0x5202, &[0, 5, 0, 0, 3, 0, 5, 0, 0, 3]), (0x5201, &[0, 5, 0, 13]),
        ] {
            assert_eq!(translate(code, bad, &[2]), None);
        }
    }

    #[test]
    fn identification_preserves_limits_and_only_declares_supported_messages() {
        let mut hu = nac();
        hu.messages_received_from_device = IdentificationInformation::pack_ids(&[0x5201]);
        hu.route_guidance_display_component
            .push(RouteGuidanceDisplayComponent {
                identifier: 3,
                ..Default::default()
            });
        let profile = RouteGuidanceProfile::from_head_unit(&hu);
        let mut phone = IdentificationInformation::default();
        profile.advertise(&mut phone);
        assert_eq!(profile.wireless_id(2), Some(4));
        assert_eq!(profile.wireless_id(3), Some(3));
        assert_eq!(
            phone.route_guidance_display_component[0].max_guidance_maneuver_storage_capacity,
            Some(6)
        );
        assert!(phone.wants_rx(0x5201));
        assert!(!phone.wants_rx(0x5202));
        assert!(!phone.wants_rx(0x5204));
        let unknown: CsmPacketBox = RouteGuidanceUpdate {
            route_guidance_display_component_id: vec![99],
            ..Default::default()
        }
        .into();
        assert!(profile.to_head_unit(&unknown, &[2, 3]).is_none());
        let mut bridge = GuidanceBridge::default();
        bridge.replace_profile(profile.clone());
        let (peer, phone) = peer();
        bridge.phone_ready(phone, profile);
        bridge.start(start(&[]));
        bridge.stop(&[2]);
        bridge.start(start(&[999]));
        assert_eq!(
            *peer.0.lock().unwrap(),
            [
                wire(&start(&[4])),
                wire(&start(&[3])),
                wire(&StopRouteGuidanceUpdates {
                    route_guidance_display_component_id: vec![4]
                })
            ]
        );
        assert_eq!(bridge.active.keys().copied().collect::<Vec<_>>(), vec![3]);
    }
}
