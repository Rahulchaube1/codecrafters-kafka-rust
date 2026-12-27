use codecrafters_kafka::metadata::LogStore;
use codecrafters_kafka::server;
use std::env;
use std::sync::Arc;

fn main() {
    let args: Vec<String> = env::args().collect();
    let props_path = args.get(1).map(|s| s.as_str());
    let store = Arc::new(LogStore::from_properties_file(props_path));

    if let Err(e) = server::serve("127.0.0.1:9092", store) {
        eprintln!("Kafka broker failed: {}", e);
        std::process::exit(1);
    }
}
