use super::proxy_screen::ScreenProxyOp;
use catplay_carplay::{
    carplay_tx::TeardownGuard,
    screen::{ScreenRelayRecord, tx::ScreenTransmitProxy},
};
use catplay_util::{EventSleeper, EventToken, event_select, mpsc, oneshot};
use log::{info, warn};

#[derive(Default)]
pub struct AltScreenManager {
    iphone_screen_rx: Option<mpsc::UnboundedReceiver<ScreenProxyOp>>,
    car_screen: Option<TeardownGuard<ScreenTransmitProxy>>,
    pending_setup: Option<oneshot::Receiver<TeardownGuard<ScreenTransmitProxy>>>,
    // The receiver waits for each ack. Holding the first record here during SETUP
    // preserves config, ClearScreen and IDR order without buffering a stream.
    pending_record: Option<(ScreenRelayRecord, oneshot::Sender<()>)>,
}

impl AltScreenManager {
    pub fn set_iphone_screen(&mut self, channel: mpsc::UnboundedReceiver<ScreenProxyOp>) -> Option<TeardownGuard<ScreenTransmitProxy>> {
        let previous = self.reset();
        self.iphone_screen_rx = Some(channel);
        previous
    }

    pub fn set_pending_setup(&mut self, pending: oneshot::Receiver<TeardownGuard<ScreenTransmitProxy>>) {
        self.pending_setup = Some(pending);
    }

    pub fn reset(&mut self) -> Option<TeardownGuard<ScreenTransmitProxy>> {
        self.iphone_screen_rx = None;
        self.pending_setup = None;
        self.pending_record = None;
        self.car_screen.take()
    }

    pub async fn reconcile(&mut self) -> Option<TeardownGuard<ScreenTransmitProxy>> {
        if let Some(pending) = self.pending_setup.as_mut()
            && let Some(result) = pending.take()
        {
            self.pending_setup = None;
            match result {
                Ok(screen) if self.iphone_screen_rx.is_some() => {
                    self.car_screen = Some(screen);
                    info!("Alt screen is ready to receive iPhone frames");
                }
                Ok(screen) => return Some(screen),
                Err(_) => {
                    self.pending_record = None;
                    log::error!("Alt screen SETUP did not complete, dropping iPhone alt screen frames");
                }
            }
        }

        match self.iphone_screen_rx.as_mut().and_then(|rx| rx.take()) {
            Some(ScreenProxyOp::IphoneRelay { record, consumed }) => self.pending_record = Some((record, consumed)),
            Some(ScreenProxyOp::IphoneStreamFinish) => {
                info!("iPhone has finished its alt screen stream");
                self.iphone_screen_rx = None;
                self.pending_record = None;
                return self.car_screen.take();
            }
            _ => {}
        }

        if self.pending_setup.is_none()
            && let Some((record, consumed)) = self.pending_record.take()
            && let Some(screen) = self.car_screen.as_mut()
        {
            match screen.push_relay(record).await {
                Ok(()) => {
                    let _ = consumed.send(());
                }
                Err(err) => warn!("Cluster video: USB relay closed: {err}"),
            }
        }
        None
    }
}

impl EventSleeper for AltScreenManager {
    async fn sleep(&mut self) -> Option<EventToken> {
        event_select!(self.iphone_screen_rx, self.pending_setup)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use catplay_util::notify::Notify;
    use futures::executor::block_on;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use std::time::Duration;

    /// Car stream that sets `torn_down` once it is dropped, which is what triggers the TEARDOWN towards the car.
    fn car_screen(torn_down: &Arc<AtomicBool>) -> TeardownGuard<ScreenTransmitProxy> {
        let proxy = ScreenTransmitProxy::new(
            Duration::ZERO,
            Default::default(),
            Default::default(),
            Notify::new(),
            Notify::new(),
            1,
        );
        let torn_down = torn_down.clone();
        TeardownGuard::new(proxy, move || torn_down.store(true, Ordering::SeqCst))
    }

    /// Wait for the next event and reconcile it, like the event loop of the car manager does.
    fn step(manager: &mut AltScreenManager) -> Option<TeardownGuard<ScreenTransmitProxy>> {
        block_on(async {
            manager.sleep().await;
            manager.reconcile().await
        })
    }

    #[test]
    fn completed_setup_is_kept_until_iphone_finishes() {
        let torn_down = Arc::new(AtomicBool::new(false));
        let mut manager = AltScreenManager::default();
        let (iphone_tx, iphone_rx) = mpsc::unbounded();
        let (setup_tx, setup_rx) = oneshot::channel();

        assert!(manager.set_iphone_screen(iphone_rx).is_none());
        manager.set_pending_setup(setup_rx);

        let _ = setup_tx.send(car_screen(&torn_down));
        assert!(step(&mut manager).is_none());
        assert!(!torn_down.load(Ordering::SeqCst));

        let _ = iphone_tx.unbounded_send(ScreenProxyOp::IphoneStreamFinish);
        let screen = step(&mut manager).expect("car screen should be returned for teardown");
        drop(screen);
        assert!(torn_down.load(Ordering::SeqCst));
    }

    #[test]
    fn iphone_finishing_during_setup_returns_car_screen_for_teardown() {
        let torn_down = Arc::new(AtomicBool::new(false));
        let mut manager = AltScreenManager::default();
        let (iphone_tx, iphone_rx) = mpsc::unbounded();
        let (setup_tx, setup_rx) = oneshot::channel();

        manager.set_iphone_screen(iphone_rx);
        manager.set_pending_setup(setup_rx);

        // The iPhone tears down its alt screen before the car SETUP has completed.
        let _ = iphone_tx.unbounded_send(ScreenProxyOp::IphoneStreamFinish);
        assert!(step(&mut manager).is_none());

        let _ = setup_tx.send(car_screen(&torn_down));
        let screen = step(&mut manager).expect("late car screen should be returned for teardown");
        drop(screen);
        assert!(torn_down.load(Ordering::SeqCst));
    }

    #[test]
    fn failed_setup_is_ignored() {
        let mut manager = AltScreenManager::default();
        let (iphone_tx, iphone_rx) = mpsc::unbounded();
        let (setup_tx, setup_rx) = oneshot::channel::<TeardownGuard<ScreenTransmitProxy>>();

        manager.set_iphone_screen(iphone_rx);
        manager.set_pending_setup(setup_rx);

        // The car manager drops the sender when the car SETUP fails.
        drop(setup_tx);
        assert!(step(&mut manager).is_none());

        let _ = iphone_tx.unbounded_send(ScreenProxyOp::IphoneStreamFinish);
        assert!(step(&mut manager).is_none());
    }

    #[test]
    fn new_iphone_stream_returns_previous_car_screen() {
        let torn_down = Arc::new(AtomicBool::new(false));
        let mut manager = AltScreenManager::default();
        let (_iphone_tx, iphone_rx) = mpsc::unbounded();
        let (setup_tx, setup_rx) = oneshot::channel();

        manager.set_iphone_screen(iphone_rx);
        manager.set_pending_setup(setup_rx);
        let _ = setup_tx.send(car_screen(&torn_down));
        assert!(step(&mut manager).is_none());

        let (_iphone_tx, iphone_rx) = mpsc::unbounded();
        assert!(manager.set_iphone_screen(iphone_rx).is_some());
    }

    #[test]
    fn reset_returns_car_screen_once() {
        let torn_down = Arc::new(AtomicBool::new(false));
        let mut manager = AltScreenManager::default();
        let (_iphone_tx, iphone_rx) = mpsc::unbounded();
        let (setup_tx, setup_rx) = oneshot::channel();

        manager.set_iphone_screen(iphone_rx);
        manager.set_pending_setup(setup_rx);
        let _ = setup_tx.send(car_screen(&torn_down));
        assert!(step(&mut manager).is_none());

        assert!(manager.reset().is_some());
        assert!(manager.reset().is_none());
    }
}
