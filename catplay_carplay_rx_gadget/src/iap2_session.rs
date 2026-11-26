use std::{collections::BTreeMap, fmt, time::Instant};

use async_trait::async_trait;
use crate::RouteGuidanceProfile;
use catplay_iap2_client::{CsmClientHandleRef, CsmFileTransferEvent, CsmSession, CsmSessionResult, tokio::ClientSessionHelper};
use catplay_mfi::MfiDeficeRef;
use catplay_util::{mpsc, oneshot};
use log::{debug, info, warn};
use macaddr::MacAddr6;

use catplay_csm::{
    decoder::{CsmFlag, CsmPacketBox, CsmPacketId, CsmUnknownPacket},
    msg::*,
};

/// A CSM session to connect with iPhone's iAP2 over USB, Bluetooth(Wi-Fi details advertisement only), or AirPlay RTSP transports.
pub struct CarPlayServerSession {
    mfi: Option<MfiDeficeRef>,
    identity: CarPlaySessionIdentity,
    start: Instant,

    id: IdentificationInformation,
    wifi: Option<AccessoryWiFiConfigurationInformation>,

    now_playing: Option<NowPlayingUpdate>,
    now_playing_next_cover_art: Option<u8>,
    incoming_artwork: BTreeMap<u8, Instant>,
    now_playing_summary: NowPlayingSummary,
    early_artwork: Option<(u8, Vec<u8>)>,

    gps_sub: bool,
    guidance_identified: bool,
    guidance_authenticated: bool,
    guidance_handle: Option<CsmClientHandleRef>,

    events_rx: mpsc::UnboundedReceiver<CarPlayServerSessionEventRx>,
    events_tx: mpsc::UnboundedSender<CarPlayServerSessionEventTx>,
}

#[derive(Debug, Clone)]
pub struct CarPlaySessionIdentity {
    pub name: String,             //  "MB Infotainment"
    pub model_identifier: String, // "MB_B-H-3"
    pub manufacturer: String,     // "Mercedes-Benz"
    pub serial_number: String,
    pub firmware_version: String,
    pub hardware_version: String,
    pub display_name: String, //  "MB Infotainment 29172"

    // USB transport (value should be 1; 1st interface on the gadget)
    pub ncm_iface: Option<u8>,

    // Wireless transport
    pub bt_mac: Option<MacAddr6>,
    pub wifi_ssid: Option<String>,
    pub wifi_passphrase: Option<String>,
    pub wifi_is_wpa: bool,
    pub wifi_channel: Option<u8>,

    /// Whether current session will be USB or Bluetooth/AirPlay one; some operations are illegal depending on the mode and will kill the connection.
    pub is_usb_transport: bool,

    pub has_gps: bool,

    /// Whether NowPlaying should be subscribed; useless for a temporary Bluetooth connection during CarPlay pairing.
    pub wants_now_playing: bool,

    /// The session runs inside a wireless CarPlay session (iAP2 over the AirPlay events channel).
    /// The iPhone rejects an Identify without `WirelessCarPlayTransportComponent` there, even though
    /// no Wi-Fi credentials are exchanged on this channel.
    pub over_wireless_carplay: bool,
    pub route_guidance: RouteGuidanceProfile,
}

impl Default for CarPlaySessionIdentity {
    fn default() -> Self {
        Self {
            name: "CatPlay".into(),
            model_identifier: "CatPlay".into(),
            manufacturer: "CatPlay".into(),
            serial_number: "123456789".into(),
            firmware_version: "1.0".into(),
            hardware_version: "1.0".into(),
            display_name: "CatPlay HU".into(),
            ncm_iface: None,
            bt_mac: None,
            wifi_ssid: None,
            wifi_passphrase: None,
            wifi_is_wpa: true,
            wifi_channel: None,
            is_usb_transport: false,
            has_gps: false,
            wants_now_playing: false,
            over_wireless_carplay: false,
            route_guidance: RouteGuidanceProfile::default(),
        }
    }
}

#[allow(clippy::large_enum_variant)]
pub enum CarPlayServerSessionEventTx {
    /// The iAP2 session with the iPhone is up; the handle can be used to send to the iPhone.
    SessionStarted(CsmClientHandleRef),
    /// The iAP2 session with the iPhone is gone.
    SessionEnded,

    /// iPhone requests regular GPS updates.
    StartLocationInformation(StartLocationInformation),
    /// iPhone no longer needs regular GPS updates.
    StopLocationInformat(StopLocationInformation),

    /// Snapshot the USB display description before answering wireless identification.
    RequestGuidanceProfile(oneshot::Sender<RouteGuidanceProfile>),
    GuidanceReady(CsmClientHandleRef, RouteGuidanceProfile),
    GuidanceUpdate(CsmClientHandleRef, CsmPacketBox),
    GuidanceClosed(CsmClientHandleRef),

    /// Current status of NowPlaying; deltas are already automatically merged for convenience.
    NowPlayingMerged(NowPlayingUpdate),
    /// Transfer of new cover art was started.
    ///
    /// User can decide if the previous cover art should be shown temporarly or a placeholder should be shown instead.
    CoverArtInvalidated,
    /// Transfer of cover art has failed(for example, the size was insane).
    /// No automatic retries are expected until the current track changes.
    CoverArtFailure,
    /// JPEG data of latest cover art.
    ///
    /// Empty buffer may mean "no cover art available" or that it's being fetched from the internet and a real one will follow.
    CoverArt(Vec<u8>),
}

pub enum CarPlayServerSessionEventRx {
    /// Feed GPS GPRMC data.
    FeedGpsGprmc(GPRMCDataStatusValuesNotification),
    /// Feed GPS NMEA data.
    FeedGpsNmea(LocationInformation),
}

#[derive(Default, Eq, PartialEq)]
struct NowPlayingSummary {
    title: Option<String>,
    artists: Option<String>,
    album: Option<String>,
}

impl NowPlayingSummary {
    fn from_update(update: &NowPlayingUpdate) -> Self {
        let Some(media_item) = &update.media_item_attributes else {
            return Self::default();
        };

        Self {
            title: media_item.media_item_title.clone(),
            artists: media_item.media_item_artist.clone(),
            album: media_item.media_item_album_title.clone(),
        }
    }
}

impl fmt::Display for NowPlayingSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let title = self.title.as_deref().filter(|s| !s.is_empty());
        let artists = self.artists.as_deref().filter(|s| !s.is_empty());
        let album = self.album.as_deref().filter(|s| !s.is_empty());

        match (title, artists, album) {
            (Some(title), Some(artists), Some(album)) => write!(f, "{title} - {artists} ({album})"),
            (Some(title), Some(artists), None) => write!(f, "{title} - {artists}"),
            (Some(title), None, Some(album)) => write!(f, "{title} ({album})"),
            (Some(title), None, None) => f.write_str(title),
            (None, Some(artists), Some(album)) => write!(f, "{artists} ({album})"),
            (None, Some(artists), None) => f.write_str(artists),
            (None, None, Some(album)) => f.write_str(album),
            (None, None, None) => f.write_str("<unknown>"),
        }
    }
}

impl CarPlayServerSession {
    fn publish(&mut self, event: CarPlayServerSessionEventTx) {
        let _ = self.events_tx.unbounded_send(event);
    }

    pub fn on_event(&mut self, ev: CarPlayServerSessionEventRx, _handle: CsmClientHandleRef) {
        match ev {
            CarPlayServerSessionEventRx::FeedGpsGprmc(packet) => {
                if self.gps_sub {
                    _handle.send(&packet);
                } else {
                    log::warn!("Ignoring GPRMC because GPS sub is inactive");
                }
            }
            CarPlayServerSessionEventRx::FeedGpsNmea(packet) => {
                if self.gps_sub {
                    _handle.send(&packet);
                } else {
                    log::warn!("Ignoring NMEA because GPS sub is inactive");
                }
            }
        }
    }

    pub fn on_now_playing(&mut self, np: NowPlayingUpdate) {
        let item = np.media_item_attributes.as_ref();
        let old = self
            .now_playing
            .as_ref()
            .and_then(|n| n.media_item_attributes.as_ref());
        // NowPlaying is incremental. An elapsed-time update has no track or artwork fields.
        let track_changed = old.zip(item).is_some_and(|(a, b)| {
            fn changed<T: PartialEq>(a: &Option<T>, b: &Option<T>) -> bool {
                a.as_ref().zip(b.as_ref()).is_some_and(|(a, b)| a != b)
            }
            changed(&a.media_item_persistent_identifier, &b.media_item_persistent_identifier)
                || changed(&a.media_item_title, &b.media_item_title)
                || changed(&a.media_item_artist, &b.media_item_artist)
                || changed(&a.media_item_album_title, &b.media_item_album_title)
        });
        let announced = item.and_then(|m| m.media_item_artwork_file_transfer_identifier);
        if track_changed || (announced.is_some() && announced != self.now_playing_next_cover_art) {
            if let Some(previous) = self.now_playing_next_cover_art {
                // A completion already in flight for the previous track must not be cached or shown.
                self.incoming_artwork.remove(&previous);
            }
            if let Some(artwork_file_transfer_id) = announced {
                info!("Cover art invalidated; waiting for transfer ID {artwork_file_transfer_id}");
            }
            self.now_playing_next_cover_art = announced;
            self.publish(CarPlayServerSessionEventTx::CoverArtInvalidated);
        }

        if let Some(latest) = self.now_playing.as_mut() {
            latest.deep_merge(np);
            log::debug!("Now playing: {latest:?}");
        } else {
            self.now_playing = Some(np);
        }

        if let Some(now_playing) = &self.now_playing {
            let summary = NowPlayingSummary::from_update(now_playing);
            if summary != self.now_playing_summary {
                info!("Now playing summary: {summary}");
                self.now_playing_summary = summary;
            }
        }

        self.publish(CarPlayServerSessionEventTx::NowPlayingMerged(self.now_playing.clone().unwrap()));
        if (announced.is_some() || track_changed)
            && let Some((id, data)) = self.early_artwork.take()
            && Some(id) == announced
        {
            self.publish(CarPlayServerSessionEventTx::CoverArt(data));
        }
    }

    /// The wireless bridge consumes cover art. Playback queue files have no consumer.
    pub fn now_playing_request(identity: &CarPlaySessionIdentity) -> StartNowPlayingUpdates {
        let mut req = StartNowPlayingUpdates::all();
        if identity.over_wireless_carplay {
            if let Some(playback) = req.playback_attributes.as_mut() {
                playback.playback_queue_list_avail = CsmFlag::No;
                playback.playback_queue_list_transfer_id = CsmFlag::No;
                playback.playback_queue_list_content_transfer_size = None;
            }
            req.playback_queue_list_content_transfer_info_request = None;
        }
        req
    }

    /// Like `new()`, but publishes outbound events to an existing sender (e.g. a bridge shared by
    /// successive sessions) instead of returning a fresh receiver.
    pub fn with_event_sink(
        mfi: Option<MfiDeficeRef>,
        identity: CarPlaySessionIdentity,
        events: mpsc::UnboundedSender<CarPlayServerSessionEventTx>,
    ) -> Self {
        let (mut session, _events_rx_tx, _events_tx_rx) = Self::new(mfi, identity);
        session.events_tx = events;
        session
    }

    pub fn new(
        mfi: Option<MfiDeficeRef>,
        identity: CarPlaySessionIdentity,
    ) -> (
        Self,
        mpsc::UnboundedSender<CarPlayServerSessionEventRx>,
        mpsc::UnboundedReceiver<CarPlayServerSessionEventTx>,
    ) {
        let (events_tx0, events_rx0) = mpsc::unbounded();
        let (events_tx1, events_rx1) = mpsc::unbounded();

        (
            Self {
                mfi,
                start: Instant::now(),
                id: Self::id(&identity),
                wifi: Self::wifi(&identity),
                identity,
                now_playing: None,
                now_playing_next_cover_art: None,
                incoming_artwork: BTreeMap::new(),
                now_playing_summary: NowPlayingSummary::default(),
                early_artwork: None,
                events_rx: events_rx0,
                events_tx: events_tx1,
                gps_sub: false,
                guidance_identified: false,
                guidance_authenticated: false,
                guidance_handle: None,
            },
            events_tx0,
            events_rx1,
        )
    }

    pub fn id(identity: &CarPlaySessionIdentity) -> IdentificationInformation {
        let mut id = IdentificationInformation {
            name: identity.name.clone(),
            model_identifier: identity.model_identifier.clone(),
            manufacturer: identity.manufacturer.clone(),
            serial_number: identity.serial_number.clone(),
            firmware_version: identity.firmware_version.clone(),
            hardware_version: identity.hardware_version.clone(),
            ..IdentificationInformation::default()
        };

        fn flatten_wants(groups: &[(bool, &[u16])]) -> Vec<u16> {
            let len = groups
                .iter()
                .filter_map(|(want, ids)| want.then_some(ids.len()))
                .sum();
            let mut out = Vec::with_capacity(len);
            for (want, ids) in groups {
                if *want {
                    out.extend_from_slice(ids);
                }
            }
            out
        }

        let wants_tx = [
            (
                true,
                &[
                    StartNowPlayingUpdates::PACKET_ID,
                    StopNowPlayingUpdates::PACKET_ID,
                    SetNowPlayingInformation::PACKET_ID,
                    StartCallStateUpdates::PACKET_ID,
                    StopCallStateUpdates::PACKET_ID,
                    InitiateCall::PACKET_ID,
                    StartListUpdates::PACKET_ID,
                    StopListUpdates::PACKET_ID,
                ][..],
            ),
            /* Illegal if GPS is not declared */
            (identity.has_gps, &[LocationInformation::PACKET_ID][..]),
            /* Illegal if live transport is not USB */
            (
                identity.is_usb_transport,
                &[
                    StartPowerUpdates::PACKET_ID,
                    StopPowerUpdates::PACKET_ID,
                    PowerSourceUpdate::PACKET_ID,
                ][..],
            ),
            /* Illegal if Wi-Fi capability is not declared */
            (
                identity.wifi_ssid.is_some(),
                &[AccessoryWiFiConfigurationInformation::PACKET_ID][..],
            ),
        ];

        let wants_rx = [
            (
                true,
                &[
                    NowPlayingUpdate::PACKET_ID,
                    DeviceInformationUpdate::PACKET_ID,
                    DeviceUUIDUpdate::PACKET_ID,
                    CallStateUpdate::PACKET_ID,
                    ListUpdate::PACKET_ID,
                ][..],
            ),
            /* Illegal if GPS is not declared */
            (
                identity.has_gps,
                &[StartLocationInformation::PACKET_ID, StopLocationInformation::PACKET_ID][..],
            ),
            /* Illegal if EA session is not declared */
            (
                false,
                &[
                    StartExternalAccessoryProtocolSession::PACKET_ID,
                    StopExternalAccessoryProtocolSession::PACKET_ID,
                ][..],
            ),
            /* Illegal if Wi-Fi capability is not declared */
            (
                identity.wifi_ssid.is_some(),
                &[RequestAccessoryWiFiConfigurationInformation::PACKET_ID][..],
            ),
        ];

        id.messages_sent_by_accessory = IdentificationInformation::pack_ids(&flatten_wants(&wants_tx));
        id.messages_received_from_device = IdentificationInformation::pack_ids(&flatten_wants(&wants_rx));
        id.power_providing_capability = PowerProvidingCapability::Advanced;
        id.maximum_current_drawn_from_device = 0u16;
        id.supported_language = vec!["en".into()];
        id.current_language = "en".into();
        id.vehicle_information_component = Some(VehicleInformationComponent {
            identifier: 1,
            name: "VEH_INFO_USE".into(),
            display_name: identity.display_name.clone(),
            engine_type: vec![EngineTypes::Gasoline],
            ..VehicleInformationComponent::default()
        });

        if identity.has_gps {
            id.location_information_component = Some(LocationInformationComponent {
                identifier: 4001,
                name: "LOC_USE".into(),
                global_positioning_system_fix_data: CsmFlag::Yes,
                recommended_minimum_specific_gps_transit_data: CsmFlag::Yes,
                gps_satellites_in_view: CsmFlag::No,
                vehicle_speed_data: CsmFlag::Yes,
                vehicle_gyro_data: CsmFlag::No,
                vehicle_accelerometer_data: CsmFlag::No,
                vehicle_heading_data: CsmFlag::No,
            });
        }

        if let Some(ncm_iface) = identity.ncm_iface {
            id.usb_host_transport_component = Some(USBHostTransportComponent {
                transport_component_identifier: 1001,
                transport_component_name: "USB_USE".into(),
                transport_supports_iap2_connection: CsmFlag::Yes,
                usb_host_transport_car_play_interface_number: Some(ncm_iface),
                transport_supports_car_play: CsmFlag::Yes,
                ..USBHostTransportComponent::default()
            });
        }

        if let Some(bt_mac) = identity.bt_mac {
            let mac_bytes = bt_mac.into_array();

            id.bluetooth_transport_component = vec![BluetoothTransportComponent {
                transport_component_identifier: 1,
                transport_component_name: "IAP2-Bluetooth".into(),
                transport_supports_iap2_connection: CsmFlag::Yes,
                bluetooth_transport_media_access_control_address: mac_bytes,
            }];
        }

        if identity.wifi_ssid.is_some() || identity.over_wireless_carplay {
            id.wireless_car_play_transport_component = vec![WirelessCarPlayTransportComponent {
                transport_component_identifier: 2,
                transport_component_name: "IAP2-Wireless".into(),
                transport_supports_iap2_connection: CsmFlag::Yes,
                transport_supports_car_play: CsmFlag::Yes,
                ..WirelessCarPlayTransportComponent::default()
            }];
        }

        if identity.over_wireless_carplay && !identity.route_guidance.send.is_empty() {
            identity.route_guidance.advertise(&mut id);
        }
        id
    }

    pub fn wifi(identity: &CarPlaySessionIdentity) -> Option<AccessoryWiFiConfigurationInformation> {
        let wifi_ssid = identity.wifi_ssid.clone()?;

        Some(AccessoryWiFiConfigurationInformation {
            wifi_ssid: wifi_ssid.clone(),
            passphrase: identity.wifi_passphrase.clone(),
            security_type: match (identity.wifi_is_wpa, identity.wifi_passphrase.clone()) {
                (true, Some(_)) => Some(AccessoryWiFiConfigurationSecurityType::Wpa2PersonalWpa3PersonalTransitionMode),
                (false, Some(_)) => Some(AccessoryWiFiConfigurationSecurityType::Wep),
                _ => Some(AccessoryWiFiConfigurationSecurityType::None),
            },
            channel: identity.wifi_channel,
        })
    }
}

#[async_trait]
impl CsmSession for CarPlayServerSession {
    fn preserve_wire_payload(&self, id: u16) -> bool {
        self.identity.over_wireless_carplay && self.identity.route_guidance.receive.contains(&id)
    }

    async fn start(&mut self, handle: CsmClientHandleRef) -> CsmSessionResult<()> {
        self.publish(CarPlayServerSessionEventTx::SessionStarted(handle));
        Ok(())
    }

    async fn on_file_event(&mut self, id: u8, ev: CsmFileTransferEvent, _handle: CsmClientHandleRef) -> CsmSessionResult<()> {
        match ev {
            CsmFileTransferEvent::Offer { file_type, .. } => {
                self.incoming_artwork.remove(&id);
                if self
                    .early_artwork
                    .as_ref()
                    .is_some_and(|(old_id, _)| *old_id == id)
                {
                    self.early_artwork = None;
                }
                if file_type == u16::from(catplay_csm::files::FileTransferSetupMetaType::NowPlayingArtworkData) {
                    self.incoming_artwork.insert(id, Instant::now());
                }
            }
            CsmFileTransferEvent::Completed { data, size, file_type, .. } => {
                let Some(start) = self.incoming_artwork.remove(&id) else {
                    debug!("Ignored event for file transfer id {id}");
                    return Ok(());
                };
                if file_type != u16::from(catplay_csm::files::FileTransferSetupMetaType::NowPlayingArtworkData) {
                    return Ok(());
                }
                info!("New cover art with size {size}; took {:?}", start.elapsed());
                if Some(id) == self.now_playing_next_cover_art {
                    self.publish(CarPlayServerSessionEventTx::CoverArt(data));
                } else if self.identity.over_wireless_carplay {
                    // The file and NowPlaying announcement travel on separate iAP2 channels.
                    self.early_artwork = Some((id, data));
                }
            }
            CsmFileTransferEvent::Cancelled => {
                self.incoming_artwork.remove(&id);
                if self
                    .early_artwork
                    .as_ref()
                    .is_some_and(|(old_id, _)| *old_id == id)
                {
                    self.early_artwork = None;
                }
                if Some(id) == self.now_playing_next_cover_art {
                    warn!("Cover art transfer was cancelled at file id {id}");
                    self.publish(CarPlayServerSessionEventTx::CoverArtFailure);
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn respond(&mut self, packet: CsmPacketBox, _handle: CsmClientHandleRef) -> CsmSessionResult<()> {
        if packet.cast::<CsmUnknownPacket>().is_some_and(|raw| self.preserve_wire_payload(raw.id())) {
            if self.guidance_handle.is_some() {
                self.publish(CarPlayServerSessionEventTx::GuidanceUpdate(_handle, packet));
            }
            return Ok(());
        }
        debug!("Received from iPhone @ {:?}: {:?}", Instant::now() - self.start, packet);

        if self.identity.over_wireless_carplay && self.identity.route_guidance.updates_enabled() {
            if packet.cast::<StartIdentification>().is_some() {
                self.guidance_identified = false;
                if let Some(active) = self.guidance_handle.take() {
                    self.publish(CarPlayServerSessionEventTx::GuidanceClosed(active));
                }
            }
            self.guidance_identified |= packet.cast::<IdentificationAccepted>().is_some();
            self.guidance_authenticated |= packet.cast::<AuthenticationSucceeded>().is_some();
            if self.guidance_identified && self.guidance_authenticated && self.guidance_handle.is_none() {
                self.guidance_handle = Some(_handle.clone());
                self.publish(CarPlayServerSessionEventTx::GuidanceReady(
                    _handle.clone(),
                    self.identity.route_guidance.clone(),
                ));
            }
        }
        if packet.cast::<RouteGuidanceUpdate>().is_some()
            || packet.cast::<RouteGuidanceManeuverInformation>().is_some()
            || packet.cast::<LaneGuidanceInformation>().is_some()
        {
            if self.guidance_handle.is_some() {
                self.publish(CarPlayServerSessionEventTx::GuidanceUpdate(_handle, packet));
            }
            return Ok(());
        }

        if let Some(np) = packet.cast::<NowPlayingUpdate>() {
            self.on_now_playing(np.clone());
        }

        if let Some(start_location) = packet.cast::<StartLocationInformation>() {
            self.gps_sub = true;
            self.publish(CarPlayServerSessionEventTx::StartLocationInformation(start_location.clone()));
        }

        if let Some(stop_location) = packet.cast::<StopLocationInformation>() {
            self.gps_sub = false;
            self.publish(CarPlayServerSessionEventTx::StopLocationInformat(stop_location.clone()));
        }

        if packet.cast::<AuthenticationSucceeded>().is_some() {
            // _handle.send(&StartPowerUpdates {
            //     maximum_current_drawn_from_accessory: CsmFlag::Yes,
            //     device_battery_will_charge_if_power_is_present: CsmFlag::Yes,
            //     ..StartPowerUpdates::default()
            // })?;
            // _handle.send(&PowerSourceUpdate {
            //     available_current_for_device: Some(1000),
            //     device_battery_should_charge_if_power_is_present: Some(true),
            // })?;

            if self.identity.wants_now_playing {
                _handle.send(&Self::now_playing_request(&self.identity))?;
            }
        }

        if ClientSessionHelper::handle_auth(self.mfi.clone(), &packet, _handle.clone()).await? {
            debug!("Handled auth");
            return Ok(());
        }

        let mut accepted = false;
        let mut responded_to_wifi = false;

        if ClientSessionHelper::handle_id(&packet, _handle.clone(), &mut accepted, &self.id).await? {
            debug!("Handled id");
            // if accepted {}
            return Ok(());
        }

        if let Some(wifi) = self.wifi.as_ref()
            && ClientSessionHelper::handle_wifi(&packet, _handle.clone(), &mut responded_to_wifi, wifi).await?
        {
            debug!("Handled wifi");
            return Ok(());
        }

        return Ok(());
    }
}

impl Drop for CarPlayServerSession {
    fn drop(&mut self) {
        if let Some(handle) = self.guidance_handle.take() {
            self.publish(CarPlayServerSessionEventTx::GuidanceClosed(handle));
        }
        self.publish(CarPlayServerSessionEventTx::SessionEnded);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn artwork_tracks_first_item_metadata_deltas_and_reused_file_ids() {
        let (mut session, _, _) = CarPlayServerSession::new(None, CarPlaySessionIdentity::default());
        let item = |title: &str, id| NowPlayingUpdate {
            media_item_attributes: Some(NowPlayingUpdateMediaItemAttributes {
                media_item_title: Some(title.into()),
                media_item_artwork_file_transfer_identifier: id,
                ..Default::default()
            }),
            playback_attributes: None,
        };
        session.on_now_playing(item("A", Some(128)));
        assert_eq!(session.now_playing_next_cover_art, Some(128));
        session.on_now_playing(NowPlayingUpdate::default());
        assert_eq!(session.now_playing_next_cover_art, Some(128));
        session.on_now_playing(item("B", None));
        assert_eq!(session.now_playing_next_cover_art, None);
        session.on_now_playing(item("B", Some(128)));
        assert_eq!(session.now_playing_next_cover_art, Some(128));
    }

    #[test]
    fn wireless_identity_keeps_the_wifi_component_distinct_from_the_nac_cluster() {
        let nac = IdentificationInformation {
            route_guidance_display_component: vec![RouteGuidanceDisplayComponent {
                identifier: 2,
                name: "Cluster".into(),
                ..Default::default()
            }],
            messages_sent_by_accessory: IdentificationInformation::pack_ids(&[0x5200, 0x5203]),
            messages_received_from_device: IdentificationInformation::pack_ids(&[0x5201, 0x5202, 0x5204]),
            ..Default::default()
        };
        let identity = CarPlaySessionIdentity {
            over_wireless_carplay: true,
            wants_now_playing: true,
            route_guidance: RouteGuidanceProfile::from_head_unit(&nac),
            ..Default::default()
        };
        let id = CarPlayServerSession::id(&identity);
        assert_eq!(id.wireless_car_play_transport_component[0].transport_component_identifier, 2);
        assert_eq!(id.route_guidance_display_component[0].identifier, 3);
        assert!(id.wants_tx(0x5200) && id.wants_rx(0x5204));
        assert!(id.wants_tx(StartNowPlayingUpdates::PACKET_ID) && id.wants_rx(NowPlayingUpdate::PACKET_ID));
    }

    #[test]
    fn wireless_now_playing_requests_artwork_but_skips_queue_files() {
        let identity = CarPlaySessionIdentity {
            wants_now_playing: true,
            over_wireless_carplay: true,
            ..CarPlaySessionIdentity::default()
        };
        let req = CarPlayServerSession::now_playing_request(&identity);

        let attrs = req.media_item_attributes.expect("media item attributes");
        assert_eq!(attrs.media_item_artwork_file_transfer_identifier, CsmFlag::Yes);
        assert_eq!(attrs.media_item_title, CsmFlag::Yes);
        let playback = req.playback_attributes.expect("playback attributes");
        assert_eq!(playback.playback_queue_list_avail, CsmFlag::No);
        assert_eq!(playback.playback_queue_list_transfer_id, CsmFlag::No);
        assert_eq!(playback.playback_queue_list_content_transfer_size, None);
        assert!(
            req.playback_queue_list_content_transfer_info_request
                .is_none()
        );
    }

    #[test]
    fn other_transports_keep_the_full_now_playing_request() {
        let req = CarPlayServerSession::now_playing_request(&CarPlaySessionIdentity::default());
        assert_eq!(req, StartNowPlayingUpdates::all());
    }

    #[test]
    fn carplay_channel_identify_declares_wireless_transport_without_wifi() {
        let identity = CarPlaySessionIdentity {
            over_wireless_carplay: true,
            ..CarPlaySessionIdentity::default()
        };
        let id = CarPlayServerSession::id(&identity);

        assert_eq!(id.wireless_car_play_transport_component.len(), 1);
        assert_eq!(
            id.wireless_car_play_transport_component[0].transport_supports_car_play,
            CsmFlag::Yes
        );
        assert_eq!(
            id.wireless_car_play_transport_component[0].transport_supports_iap2_connection,
            CsmFlag::Yes
        );
    }

    #[test]
    fn dropping_session_publishes_session_ended() {
        let (tx, mut rx) = mpsc::unbounded();
        let session = CarPlayServerSession::with_event_sink(None, CarPlaySessionIdentity::default(), tx);
        drop(session);

        assert!(matches!(rx.try_next(), Ok(Some(CarPlayServerSessionEventTx::SessionEnded))));
    }

    #[test]
    fn default_identity_declares_no_wireless_transport() {
        let id = CarPlayServerSession::id(&CarPlaySessionIdentity::default());
        assert!(id.wireless_car_play_transport_component.is_empty());
    }
}
