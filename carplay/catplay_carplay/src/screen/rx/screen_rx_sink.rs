use async_trait::async_trait;
use catplay_util::AsyncShutdownDyn;

use crate::{
    rtsp_frame::RtspResult,
    video::{AvccConfigExtended, EncodedVideoFrame},
};

/// Optional destination for an already encoded stream going to another CarPlay display.
#[async_trait]
pub trait ScreenRelaySink: Send {
    async fn relay(&mut self, record: crate::screen::ScreenRelayRecord) -> RtspResult<()>;
}

/// Receiver sink for screen frames.
#[async_trait]
pub trait ScreenReceiverSink: Send + AsyncShutdownDyn + 'static {
    /// Per-stream capabilities returned by the downstream display for this SETUP.
    fn take_setup_features(&mut self) -> Option<Vec<crate::msg::ControllerFeature>> {
        None
    }

    fn relay_sink(&mut self) -> Option<&mut dyn ScreenRelaySink> {
        None
    }

    /// Initialize the sink by opening resources like the screen or GPU decoder.
    ///
    /// Any errors returned here are critical and will terminate the session.
    async fn init(&mut self) -> RtspResult<()>;

    /// Process the original ClearScreen control record for sinks which drive a remote display.
    async fn clear_screen(&mut self, _frame: crate::screen::ScreenFrame) -> RtspResult<()> {
        Ok(())
    }

    /// Set first or updated AVCC stream config.
    ///
    /// This will always happen before first frame.
    async fn set_avcc_config(&mut self, _config: AvccConfigExtended) -> RtspResult<()> {
        Ok(())
    }

    /// A received frame is provided for consumption(to be scheduled by the user for presentation as close to PTS as possible).
    ///
    /// Any errors returned here are critical and will result in session termination.
    async fn process_frame(&mut self, frame: EncodedVideoFrame) -> RtspResult<()>;
}

pub type ScreenReceiverSinkBox = Box<dyn ScreenReceiverSink>;
