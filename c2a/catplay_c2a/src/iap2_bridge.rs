//! Bridge between the dongle's two iAP2 sessions: the iPhone (over wireless CarPlay) and the head
//! unit (over USB). The relays here are I/O-free; the task in this module feeds them events and
//! sends what they return.

mod guidance;
use guidance::GuidanceBridge;
use catplay_carplay_rx_gadget::{CarPlayServerSessionEventTx, RouteGuidanceProfile};
use catplay_carplay_tx_gadget::carplay_client_session::{CarPlayClientSessionEventTx, now_playing_cleared};
use catplay_csm::{
    files::FileTransferSetupMetaType,
    msg::{NowPlayingUpdate, NowPlayingUpdateMediaItemAttributes},
};
use catplay_iap2_client::CsmClientHandleRef;
use catplay_util::{AbortOnDropHandle, mpsc, spawn};
use futures::{StreamExt, select};
use log::{info, warn};

/// Owns the bridge task; sessions get senders to publish into it.
pub struct Iap2Bridge {
    phone_tx: mpsc::UnboundedSender<CarPlayServerSessionEventTx>,
    head_unit_tx: mpsc::UnboundedSender<CarPlayClientSessionEventTx>,
    _task: AbortOnDropHandle<()>,
}

impl Iap2Bridge {
    /// Must be called inside the tokio runtime.
    pub fn start() -> Self {
        let (phone_tx, phone_rx) = mpsc::unbounded();
        let (head_unit_tx, head_unit_rx) = mpsc::unbounded();
        let task = spawn(run(phone_rx, head_unit_rx));
        Self {
            phone_tx,
            head_unit_tx,
            _task: task,
        }
    }

    pub fn phone_events(&self) -> mpsc::UnboundedSender<CarPlayServerSessionEventTx> {
        self.phone_tx.clone()
    }

    pub fn head_unit_events(&self) -> mpsc::UnboundedSender<CarPlayClientSessionEventTx> {
        self.head_unit_tx.clone()
    }
}

async fn run(
    mut phone: mpsc::UnboundedReceiver<CarPlayServerSessionEventTx>,
    mut head_unit: mpsc::UnboundedReceiver<CarPlayClientSessionEventTx>,
) {
    let mut now_playing = NowPlayingRelay::default();
    let mut artwork = ArtworkRelay::default();
    let mut guidance = GuidanceBridge::default();
    // A firmware recipe can set the default at build time. A service override wins for bench comparisons.
    let runtime_guidance = std::env::var("CATPLAY_IAP2_ROUTE_GUIDANCE").ok();
    let suppress_guidance = runtime_guidance
        .as_deref()
        .or(option_env!("CATPLAY_IAP2_ROUTE_GUIDANCE"))
        == Some("0");
    if suppress_guidance {
        info!("iAP2 bridge: route guidance relay disabled");
    }
    let mut head_unit_handle: Option<CsmClientHandleRef> = None;

    loop {
        select! {
            ev = phone.next() => match ev {
                Some(CarPlayServerSessionEventTx::RequestGuidanceProfile(reply)) => { let _ = reply.send(guidance.profile.clone()); }
                Some(CarPlayServerSessionEventTx::GuidanceReady(handle, profile)) => guidance.phone_ready(handle, profile),
                Some(CarPlayServerSessionEventTx::GuidanceClosed(handle)) => guidance.phone_closed(&handle),
                Some(CarPlayServerSessionEventTx::GuidanceUpdate(handle, packet)) => {
                    guidance.update(&handle, packet, head_unit_handle.as_ref());
                }
                Some(CarPlayServerSessionEventTx::NowPlayingMerged(np)) => {
                    let out = now_playing.phone_now_playing(np);
                    forward(&mut head_unit_handle, out);
                }
                Some(CarPlayServerSessionEventTx::SessionEnded) => {
                    artwork.replace(Vec::new());
                    let out = now_playing.phone_ended();
                    forward(&mut head_unit_handle, out);
                }
                Some(CarPlayServerSessionEventTx::CoverArt(data)) => artwork.replace(data),
                Some(CarPlayServerSessionEventTx::CoverArtInvalidated | CarPlayServerSessionEventTx::CoverArtFailure) => artwork.invalidate(),
                Some(_) => {}
                None => break,
            },
            ev = head_unit.next() => match ev {
                Some(CarPlayClientSessionEventTx::GuidanceIdentity(id)) => {
                    let mut profile = RouteGuidanceProfile::from_head_unit(&id);
                    profile.suppress_updates = suppress_guidance;
                    guidance.replace_profile(profile);
                }
                Some(CarPlayClientSessionEventTx::GuidanceStart(request)) => guidance.start(request),
                Some(CarPlayClientSessionEventTx::GuidanceStop(request)) => guidance.stop(&request.route_guidance_display_component_id),
                Some(CarPlayClientSessionEventTx::SessionStarted(handle)) => {
                    guidance.replace_profile(Default::default());
                    info!("iAP2 bridge: head unit session started");
                    head_unit_handle = Some(handle);
                    artwork.sent_image = false;
                    artwork.in_flight = None;
                    artwork.subscribe(false);
                    now_playing.head_unit_started();
                }
                Some(CarPlayClientSessionEventTx::NowPlayingRequested { artwork: requested }) => {
                    artwork.subscribe(requested);
                    let out = now_playing.head_unit_requested();
                    forward(&mut head_unit_handle, out);
                }
                Some(CarPlayClientSessionEventTx::NowPlayingStopped) => {
                    artwork.subscribe(false);
                    now_playing.head_unit_stopped();
                }
                Some(CarPlayClientSessionEventTx::SessionEnded) => {
                    info!("iAP2 bridge: head unit session ended");
                    head_unit_handle = None;
                    guidance.replace_profile(Default::default());
                    artwork.in_flight = None;
                    artwork.subscribe(false);
                    now_playing.head_unit_ended();
                }
                Some(CarPlayClientSessionEventTx::ArtworkTransferEnded { id, success }) => {
                    artwork.finished(id, success);
                }
                None => break,
            },
        }
        if let Some(handle) = &head_unit_handle {
            artwork.flush(handle.as_ref());
        }
    }
}

/// Keep only the current cover. A new USB subscription replays it once, even if the
/// phone finished its transfer before the head unit subscribed. Send a clear only after real artwork.
#[derive(Default)]
struct ArtworkRelay {
    data: Option<Vec<u8>>,
    subscribed: bool,
    pending: bool,
    sent_image: bool,
    // A new announcement supersedes an unfinished USB transfer using a different ID.
    in_flight: Option<u8>,
}

impl ArtworkRelay {
    fn finished(&mut self, id: u8, success: bool) {
        if self.in_flight != Some(id) {
            return;
        }
        self.in_flight = None;
        if !success {
            warn!("iAP2 bridge: head unit rejected artwork transfer {id}");
        }
    }

    fn subscribe(&mut self, requested: bool) {
        self.subscribed = requested;
        self.pending = requested && self.data.is_some();
    }

    fn invalidate(&mut self) {
        // An incoming transfer is starting; the next Completed event may carry real artwork.
        self.data = None;
        self.pending = false;
    }

    fn replace(&mut self, data: Vec<u8>) {
        if self.data.as_ref() != Some(&data) {
            self.data = Some(data);
            self.pending = true;
        }
    }

    fn flush(&mut self, handle: &dyn catplay_iap2_client::CsmClientHandle) {
        if !self.subscribed || !self.pending {
            return;
        }
        let Some(data) = &self.data else { return };
        if data.is_empty() && !self.sent_image {
            self.pending = false;
            return;
        }
        let Some(id) = handle.send_file_reserve() else { return };
        let update = NowPlayingUpdate {
            media_item_attributes: Some(NowPlayingUpdateMediaItemAttributes {
                media_item_artwork_file_transfer_identifier: Some(id),
                ..Default::default()
            }),
            playback_attributes: None,
        };
        if let Err(err) = handle.send(&update) {
            handle.cancel_reserved_file(id);
            warn!("iAP2 bridge: could not announce artwork: {err}");
            return;
        }
        if let Some(old) = self.in_flight.take() {
            handle.cancel_active_file(old);
        }
        self.sent_image = !data.is_empty();
        handle.send_file(id, FileTransferSetupMetaType::NowPlayingArtworkData.into(), &[], data.clone());
        self.in_flight = Some(id);
        self.pending = false;
    }
}

/// Sends to the head unit. A closed handle is dropped; this never fails either session.
fn forward(handle: &mut Option<CsmClientHandleRef>, np: Option<NowPlayingUpdate>) {
    let (Some(h), Some(np)) = (handle.as_ref(), np) else {
        return;
    };
    if let Err(err) = h.send(&np) {
        warn!("iAP2 bridge: head unit unreachable, dropping its handle: {err}");
        handle.take();
    }
}

/// NowPlaying from the iPhone to the head unit.
#[derive(Default)]
pub struct NowPlayingRelay {
    subscribed: bool,
    latest: Option<NowPlayingUpdate>,
}

impl NowPlayingRelay {
    pub fn head_unit_started(&mut self) {
        self.subscribed = false;
    }

    /// The head unit asked for NowPlaying: it gets the latest known state, if any.
    pub fn head_unit_requested(&mut self) -> Option<NowPlayingUpdate> {
        self.subscribed = true;
        self.latest.clone()
    }

    pub fn head_unit_ended(&mut self) {
        self.subscribed = false;
    }

    /// The head unit sent StopNowPlayingUpdates: nothing more may be sent until it asks again.
    pub fn head_unit_stopped(&mut self) {
        self.subscribed = false;
    }

    /// A merged NowPlaying from the iPhone; forwarded when the head unit is subscribed.
    pub fn phone_now_playing(&mut self, mut np: NowPlayingUpdate) -> Option<NowPlayingUpdate> {
        // Transfer IDs are link-local. ArtworkRelay announces its own USB ID after receiving the file.
        if let Some(item) = np.media_item_attributes.as_mut() {
            item.media_item_artwork_file_transfer_identifier = None;
        }
        if let Some(playback) = np.playback_attributes.as_mut() {
            playback.playback_queue_list_transfer_id = None;
            playback.playback_queue_list_content_transfer = catplay_csm::decoder::CsmFlag::No;
            if playback.playback_queue_list_avail.is_some() {
                playback.playback_queue_list_avail = Some(false);
            }
        }
        self.latest = Some(np.clone());
        self.subscribed.then_some(np)
    }

    /// The iPhone is gone: clear the head unit once, so it does not keep a stale title.
    pub fn phone_ended(&mut self) -> Option<NowPlayingUpdate> {
        let had_state = self.latest.take().is_some();
        (self.subscribed && had_state).then(now_playing_cleared)
    }
}

#[cfg(test)]
mod tests {
    use catplay_csm::decoder::{AsCsmPacket, CsmPacketBox};
    use catplay_csm::msg::{NowPlayingUpdate, NowPlayingUpdateMediaItemAttributes, NowPlayingUpdatePlaybackAttributes};
    use catplay_iap2_client::{CsmClientHandle, CsmRemote, CsmSessionResult, CsmSessionStatus};
    use std::sync::Mutex;

    use super::*;

    #[derive(Default)]
    struct ArtworkSink {
        next_id: Mutex<Option<u8>>,
        announced: Mutex<Vec<u8>>,
        files: Mutex<Vec<(u8, Vec<u8>)>>,
        cancelled: Mutex<Vec<u8>>,
    }

    impl CsmClientHandle for ArtworkSink {
        fn disconnect(&self) {}
        fn is_server(&self) -> bool {
            true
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
            &CsmRemote::UsbGadget
        }
        fn status(&self) -> CsmSessionStatus {
            CsmSessionStatus::Writable
        }
        fn send(&self, packet: &dyn AsCsmPacket) -> CsmSessionResult<()> {
            let np = packet.as_csm().cast::<NowPlayingUpdate>().unwrap();
            self.announced.lock().unwrap().push(
                np.media_item_attributes
                    .as_ref()
                    .unwrap()
                    .media_item_artwork_file_transfer_identifier
                    .unwrap(),
            );
            Ok(())
        }
        fn send_all(&self, _: &[CsmPacketBox]) -> CsmSessionResult<()> {
            unreachable!()
        }
        fn send_file_reserve(&self) -> Option<u8> {
            self.next_id.lock().unwrap().take()
        }
        fn cancel_reserved_file(&self, id: u8) {
            *self.next_id.lock().unwrap() = Some(id);
        }
        fn cancel_active_file(&self, id: u8) {
            self.cancelled.lock().unwrap().push(id);
        }
        fn send_file(&self, id: u8, ty: u16, setup: &[u8], data: Vec<u8>) {
            assert_eq!(ty, u16::from(FileTransferSetupMetaType::NowPlayingArtworkData));
            assert!(setup.is_empty());
            assert_eq!(self.announced.lock().unwrap().last(), Some(&id));
            self.files.lock().unwrap().push((id, data));
        }
    }

    #[test]
    fn artwork_is_announced_once_per_subscription_using_the_usb_id_and_matching_bytes() {
        let sink = ArtworkSink::default();
        let mut relay = ArtworkRelay::default();
        relay.subscribe(true);
        relay.replace(Vec::new());
        relay.flush(&sink);
        assert!(relay.in_flight.is_none());
        relay.subscribe(false);
        relay.replace(vec![1, 2, 3]);
        *sink.next_id.lock().unwrap() = Some(129);
        relay.flush(&sink);
        assert!(sink.files.lock().unwrap().is_empty());
        relay.subscribe(true);
        relay.flush(&sink);
        relay.flush(&sink);
        relay.subscribe(false);
        relay.replace(vec![4, 5]);
        relay.flush(&sink);
        relay.subscribe(true);
        *sink.next_id.lock().unwrap() = Some(130);
        relay.flush(&sink);
        relay.finished(129, true); // late acknowledgement of the superseded transfer
        assert_eq!(relay.in_flight, Some(130));
        assert_eq!(*sink.cancelled.lock().unwrap(), vec![129]);
        relay.invalidate();
        relay.flush(&sink);
        relay.replace(Vec::new()); // explicit no-art update after an actual cover
        *sink.next_id.lock().unwrap() = Some(131);
        relay.flush(&sink);
        assert_eq!(
            *sink.files.lock().unwrap(),
            vec![(129, vec![1, 2, 3]), (130, vec![4, 5]), (131, vec![])]
        );
    }

    fn song(title: &str) -> NowPlayingUpdate {
        NowPlayingUpdate {
            media_item_attributes: Some(NowPlayingUpdateMediaItemAttributes {
                media_item_title: Some(title.into()),
                media_item_artwork_file_transfer_identifier: Some(7),
                ..NowPlayingUpdateMediaItemAttributes::default()
            }),
            playback_attributes: None,
        }
    }

    fn title(np: &NowPlayingUpdate) -> String {
        np.media_item_attributes
            .as_ref()
            .and_then(|m| m.media_item_title.clone())
            .unwrap_or_default()
    }

    #[test]
    fn queue_list_transfer_is_stripped() {
        let mut r = NowPlayingRelay::default();
        r.head_unit_started();
        r.head_unit_requested();
        let mut np = song("A");
        np.playback_attributes = Some(NowPlayingUpdatePlaybackAttributes {
            playback_queue_list_avail: Some(true),
            playback_queue_list_transfer_id: Some(5),
            ..NowPlayingUpdatePlaybackAttributes::default()
        });
        let sent = r
            .phone_now_playing(np)
            .unwrap()
            .playback_attributes
            .unwrap();
        assert_eq!(sent.playback_queue_list_transfer_id, None);
        assert_eq!(sent.playback_queue_list_avail, Some(false));
    }

    #[test]
    fn head_unit_stop_stops_forwarding() {
        let mut r = NowPlayingRelay::default();
        r.head_unit_started();
        r.head_unit_requested();
        r.head_unit_stopped();
        assert!(r.phone_now_playing(song("A")).is_none());
        assert!(r.phone_ended().is_none(), "no reset after the head unit unsubscribed");
    }

    #[test]
    fn late_subscriber_gets_latest_state() {
        let mut r = NowPlayingRelay::default();
        r.head_unit_started();
        assert!(r.phone_now_playing(song("A")).is_none(), "not subscribed yet");
        let sent = r.head_unit_requested().expect("latest state on subscribe");
        assert_eq!(title(&sent), "A");
    }

    #[test]
    fn subscribed_head_unit_gets_every_update() {
        let mut r = NowPlayingRelay::default();
        r.head_unit_started();
        assert!(r.head_unit_requested().is_none(), "nothing known yet");
        assert_eq!(title(&r.phone_now_playing(song("A")).unwrap()), "A");
        assert_eq!(title(&r.phone_now_playing(song("B")).unwrap()), "B");
    }

    #[test]
    fn artwork_id_is_stripped() {
        let mut r = NowPlayingRelay::default();
        r.head_unit_started();
        r.head_unit_requested();
        let sent = r.phone_now_playing(song("A")).unwrap();
        assert_eq!(sent.media_item_attributes.unwrap().media_item_artwork_file_transfer_identifier, None);
        let again = r.head_unit_requested().unwrap();
        assert_eq!(again.media_item_attributes.unwrap().media_item_artwork_file_transfer_identifier, None);
    }

    #[test]
    fn phone_loss_clears_head_unit_once() {
        let mut r = NowPlayingRelay::default();
        r.head_unit_started();
        r.head_unit_requested();
        r.phone_now_playing(song("A"));
        let cleared = r.phone_ended().expect("cleared state sent");
        assert_eq!(title(&cleared), "");
        assert!(r.phone_ended().is_none(), "nothing to clear twice");
        assert!(r.head_unit_requested().is_none(), "state forgotten");
    }

    #[test]
    fn phone_loss_without_data_sends_nothing() {
        let mut r = NowPlayingRelay::default();
        r.head_unit_started();
        r.head_unit_requested();
        assert!(r.phone_ended().is_none());
    }

    #[test]
    fn phone_reconnect_resumes_forwarding() {
        let mut r = NowPlayingRelay::default();
        r.head_unit_started();
        r.head_unit_requested();
        r.phone_now_playing(song("A"));
        r.phone_ended();
        assert_eq!(title(&r.phone_now_playing(song("B")).unwrap()), "B");
    }

    #[test]
    fn head_unit_loss_stops_forwarding_until_it_subscribes_again() {
        let mut r = NowPlayingRelay::default();
        r.head_unit_started();
        r.head_unit_requested();
        r.head_unit_ended();
        assert!(r.phone_now_playing(song("A")).is_none());
        r.head_unit_started();
        assert_eq!(title(&r.head_unit_requested().unwrap()), "A");
    }
}
