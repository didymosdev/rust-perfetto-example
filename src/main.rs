use perfetto_sdk::{producer::*, track_event::*, track_event_categories};
use std::error::Error;

track_event_categories! {
    pub mod perfetto_te_ns {
        ( "cat1", "Test category 1", [ "tag1" ] ),
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    // Initialize the global perfetto producer.
    // By default, it connects to the system tracing daemon (traced).
    let producer_args = ProducerInitArgsBuilder::new().backends(Backends::SYSTEM);
    Producer::init(producer_args.build());

    // Initialize global track event machinery.
    TrackEvent::init();

    // Register categories.
    perfetto_te_ns::register()?;

    println!("Perfetto SDK initialized!");

    Ok(())
}
