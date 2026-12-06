//! Any bytes as the JSON body of a control frame and its answer (`Control`, `ControlResp`),
//! a connection's hello (`Hello`), a subscription (`Subscribe`), a change of a many-stream
//! feed's set (`SubscribeMany`) or its answer (`FeedChanged`) are decoded or refused
//! without a panic, and what decodes encodes to JSON that decodes to the same value.
#![no_main]
use libfuzzer_sys::fuzz_target;
use icecore_node::proto::{Control, ControlResp, FeedChanged, Hello, Subscribe, SubscribeMany};
use serde::{Serialize, de::DeserializeOwned};

fn again<T: Serialize + DeserializeOwned>(data: &[u8]) {
    let Ok(v) = serde_json::from_slice::<T>(data) else {
        return;
    };
    let json = serde_json::to_value(&v).unwrap();
    let back: T = serde_json::from_value(json.clone()).expect("what encodes decodes");
    assert_eq!(serde_json::to_value(&back).unwrap(), json);
}

fuzz_target!(|data: &[u8]| {
    again::<Control>(data);
    again::<ControlResp>(data);
    again::<Hello>(data);
    again::<Subscribe>(data);
    again::<SubscribeMany>(data);
    again::<FeedChanged>(data);
});
