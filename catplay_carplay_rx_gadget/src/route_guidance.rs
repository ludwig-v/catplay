use std::{borrow::Cow, collections::BTreeSet};

use catplay_csm::{
    decoder::{CsmPacketBox, CsmPacketId, CsmPacketRegistry, CsmPacketWithPayload, CsmReader, CsmUnknownPacket, CsmWriter},
    msg::{
        IdentificationInformation, LaneGuidanceInformation, RouteGuidanceDisplayComponent, RouteGuidanceManeuverInformation,
        RouteGuidanceUpdate, StartRouteGuidanceUpdates, StopRouteGuidanceUpdates,
    },
};

fn maneuver_index(payload: &[u8], field: u16) -> Option<&[u8]> {
    let mut index = None;
    CsmReader::new(payload).stream_all(|param| {
        if param.id == field && index.is_none() {
            index = Some(param.value);
        }
    });
    index
}

fn trace_maneuver(code: u16, wifi: &[u8], usb: Option<&[u8]>) {
    if !log::log_enabled!(log::Level::Info) {
        return;
    }
    let field = match code {
        0x5201 => 13,
        0x5202 => 1,
        _ => return,
    };
    let input = maneuver_index(wifi, field);
    if code == 0x5201 && input.is_none() {
        return;
    }
    let prefix = |data: &[u8]| data.len().min(96);
    if let Some(usb) = usb {
        log::info!("NAC maneuver 0x{code:04x} TLV={field} wifi_index={:02x?} usb_index={:02x?} wifi_len={} usb_len={} wifi_prefix={:02x?} usb_prefix={:02x?}",
            input, maneuver_index(usb, field), wifi.len(), usb.len(), &wifi[..prefix(wifi)], &usb[..prefix(usb)]);
    } else {
        log::info!("NAC maneuver 0x{code:04x} TLV={field} wifi_index={input:02x?} dropped before USB wifi_len={} wifi_prefix={:02x?}",
            wifi.len(), &wifi[..prefix(wifi)]);
    }
}

/// Display descriptions and message IDs actually supported by the connected head unit.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RouteGuidanceProfile {
    // Original USB identifier and corresponding display on the wireless accessory.
    displays: Vec<(u16, RouteGuidanceDisplayComponent)>,
    pub send: Vec<u16>,
    pub receive: Vec<u16>,
    // Local relay policy. The peer sees the same display during identification in both modes.
    pub suppress_updates: bool,
}

impl RouteGuidanceProfile {
    pub fn updates_enabled(&self) -> bool {
        !self.suppress_updates && !self.send.is_empty()
    }

    pub fn from_head_unit(id: &IdentificationInformation) -> Self {
        if !id.wants_tx(StartRouteGuidanceUpdates::PACKET_ID) || !id.wants_rx(RouteGuidanceUpdate::PACKET_ID) {
            return Self::default();
        }
        // Identifiers must be unique. The wireless identity already uses 1 for vehicle
        // information and 2 for Wi-Fi, and can use 1001 (USB) and 4001 (location).
        let reserved = [1, 2, 1001, 4001];
        let car_ids: BTreeSet<_> = id
            .route_guidance_display_component
            .iter()
            .map(|c| c.identifier)
            .collect();
        let mut free = (3..=u16::MAX).filter(|n| !reserved.contains(n) && !car_ids.contains(n));
        let mut seen = BTreeSet::new();
        let mut profile = Self::default();
        for component in &id.route_guidance_display_component {
            let usb = component.identifier;
            if !seen.insert(usb) {
                continue;
            }
            let mut wireless = component.clone();
            if reserved.contains(&usb) {
                let Some(replacement) = free.next() else { continue };
                wireless.identifier = replacement;
            }
            profile.displays.push((usb, wireless));
        }
        if !profile.displays.is_empty() {
            profile.send = [StartRouteGuidanceUpdates::PACKET_ID, StopRouteGuidanceUpdates::PACKET_ID]
                .into_iter()
                .filter(|code| id.wants_tx(*code))
                .collect();
            profile.receive = [
                RouteGuidanceUpdate::PACKET_ID,
                RouteGuidanceManeuverInformation::PACKET_ID,
                LaneGuidanceInformation::PACKET_ID,
            ]
            .into_iter()
            .filter(|code| id.wants_rx(*code))
            .collect();
        }
        profile
    }

    pub fn advertise(&self, id: &mut IdentificationInformation) {
        id.route_guidance_display_component = self.displays.iter().map(|(_, desc)| desc.clone()).collect();
        let mut tx = IdentificationInformation::unpack_ids(&id.messages_sent_by_accessory);
        let mut rx = IdentificationInformation::unpack_ids(&id.messages_received_from_device);
        tx.extend_from_slice(&self.send);
        rx.extend_from_slice(&self.receive);
        id.messages_sent_by_accessory = IdentificationInformation::pack_ids(&tx);
        id.messages_received_from_device = IdentificationInformation::pack_ids(&rx);
    }

    pub fn targets(&self, requested: &[u16]) -> Vec<u16> {
        self.displays
            .iter()
            .map(|(id, _)| *id)
            .filter(|id| requested.is_empty() || requested.contains(id))
            .collect()
    }
    pub fn wireless_id(&self, usb: u16) -> Option<u16> {
        self.displays
            .iter()
            .find(|(id, _)| *id == usb)
            .map(|(_, desc)| desc.identifier)
    }
    pub fn usb_id(&self, wireless: u16) -> Option<u16> {
        self.displays
            .iter()
            .find(|(_, desc)| desc.identifier == wireless)
            .map(|(id, _)| *id)
    }

    /// Translate only active destinations. An omitted list in a 0x5201 applies to all subscribed displays.
    pub fn to_head_unit(&self, packet: &CsmPacketBox, active: &[u16]) -> Option<(u16, CsmPacketBox)> {
        let (code, payload) = if let Some(raw) = packet.cast::<CsmUnknownPacket>() {
            (raw.id(), Cow::Borrowed(raw.payload().as_slice()))
        } else {
            let code = CsmPacketRegistry::static_registry().id_of(packet.as_ref())?;
            (code, Cow::Owned(packet.serialize()))
        };
        if !self.receive.contains(&code) || active.is_empty() {
            return None;
        }
        let update = code == RouteGuidanceUpdate::PACKET_ID;
        let mut reader = CsmReader::new(&payload);
        let mut out = Vec::with_capacity(payload.len());
        let mut explicit = 0;
        let mut delivered = false;
        let mut valid = true;
        CsmWriter::with_vec(&mut out, |writer| {
            reader.stream_all(|param| {
                if param.id != 0 {
                    writer.write_tlv(param.id, param.value);
                    return;
                }
                explicit += 1;
                let wireless = match param.value {
                    [lo] => u16::from(*lo),
                    [hi, lo] => u16::from_be_bytes([*hi, *lo]),
                    _ => {
                        valid = false;
                        return;
                    }
                };
                if let Some(usb) = self.usb_id(wireless).filter(|id| active.contains(id)) {
                    let bytes = usb.to_be_bytes();
                    if param.value.len() == 1 && bytes[0] == 0 {
                        writer.write_tlv(0, &bytes[1..]);
                    } else {
                        writer.write_tlv(0, &bytes);
                    }
                    delivered = true;
                }
            });
            if update && explicit == 0 {
                // Preserve a broadcast unless we must narrow it to the subscribed USB displays.
                let all = self.displays.iter().all(|(id, _)| active.contains(id));
                for (id, _) in &self.displays {
                    if active.contains(id) {
                        delivered = true;
                        if !all {
                            writer.write_tlv(0, &id.to_be_bytes());
                        }
                    }
                }
            }
        });
        if !valid || !delivered || (!update && explicit != 1) || reader.take_error().is_some() {
            trace_maneuver(code, &payload, None);
            return None;
        }
        CsmPacketWithPayload::new(code, &out).ok()?;
        trace_maneuver(code, &payload, Some(&out));
        Some((code, CsmUnknownPacket(code, out).into()))
    }
}
