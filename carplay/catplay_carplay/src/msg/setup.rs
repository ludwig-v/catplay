use crate::msg::{ControllerFeature, StreamDescription, StreamDescriptionResponse};
use catplay_plist::plist_struct;

plist_struct! {
    pub struct Setup {
        pub streams: Vec<StreamDescription>,
    }
}

impl Setup {
    pub fn new(streams: &[StreamDescription]) -> Self {
        Self { streams: streams.into() }
    }
}

plist_struct! {
    pub struct SetupResponse {
        pub streams: Vec<StreamDescriptionResponse>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub enabled_features: Option<Vec<ControllerFeature>>,
    }
}

impl SetupResponse {
    pub fn new(streams: &[StreamDescriptionResponse]) -> Self {
        Self {
            streams: streams.into(),
            enabled_features: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::msg::StreamType;
    use catplay_plist::PlistSerializable;

    #[test]
    fn secondary_setup_preserves_the_head_units_feature_reply() {
        let nac: SetupResponse =
            serde_json::from_str(r#"{"streams":[{"type":111,"dataPort":38788}],"enabledFeatures":["altScreen","viewAreas"]}"#).unwrap();
        let mut wireless = SetupResponse::new(&[StreamDescriptionResponse::new_screen(StreamType::AltScreen, 41002)]);
        assert!(
            serde_json::to_value(&wireless)
                .unwrap()
                .get("enabledFeatures")
                .is_none()
        );
        wireless.enabled_features = nac.enabled_features;
        let sent = SetupResponse::pdecode(&wireless.pencode().unwrap()).unwrap();
        assert_eq!(
            sent.enabled_features,
            Some(vec![ControllerFeature::AltScreen, ControllerFeature::ViewAreas])
        );
        assert_eq!(sent.streams[0].data_port, 41002);
    }
}
