use perfetto_sdk::{producer::*, track_event::*, track_event_begin, track_event_categories, track_event_end};
use std::error::Error;

track_event_categories! {
    pub mod perfetto_te_ns {
        ( "cat1", "Test category 1", [ "tag1" ] ),
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    // 1. Initialize the SDK
    let producer_args = ProducerInitArgsBuilder::new().backends(Backends::SYSTEM);
    Producer::init(producer_args.build());
    TrackEvent::init();
    perfetto_te_ns::register()?;

    // 2. Create a Parent Track
    // We use the process track UUID as the parent for the high-level group.
    let parent_track = TrackEventTrack::register_named_track(
        "Main Pipeline", 
        0, 
        TrackEventTrack::process_track_uuid()
    )?;

    // 3. Create Sub-tracks (Children of "Main Pipeline")
    // We use the parent_track's UUID to establish the hierarchy.
    let worker_a = TrackEventTrack::register_named_track(
        "Worker A", 
        1, 
        parent_track.uuid()
    )?;

    let worker_b = TrackEventTrack::register_named_track(
        "Worker B", 
        2, 
        parent_track.uuid()
    )?;

    println!("Tracks registered. Emitting events...");

    // 4. Emit events on the hierarchy
    track_event_begin!("cat1", "Pipeline Start", |ctx: &mut EventContext| {
        ctx.set_track(&parent_track);
    });

    track_event_begin!("cat1", "Task A", |ctx: &mut EventContext| {
        ctx.set_track(&worker_a);
    });
    // ... simulate work ...
    track_event_end!("cat1", |ctx: &mut EventContext| {
        ctx.set_track(&worker_a);
    });

    track_event_begin!("cat1", "Task B", |ctx: &mut EventContext| {
        ctx.set_track(&worker_b);
    });
    // ... simulate work ...
    track_event_end!("cat1", |ctx: &mut EventContext| {
        ctx.set_track(&worker_b);
    });

    track_event_end!("cat1", |ctx: &mut EventContext| {
        ctx.set_track(&parent_track);
    });

    println!("Events emitted! Open ui.perfetto.dev to view the hierarchy.");

    Ok(())
}
