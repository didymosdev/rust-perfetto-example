use perfetto_sdk::{
    producer::*,
    tracing_session::TracingSession,
    track_event::*,
    track_event_begin, track_event_categories, track_event_end,
    pb_msg::{PbMsg, PbMsgWriter},
    heap_buffer::HeapBuffer,
    protos::config::{
        data_source_config::DataSourceConfig,
        trace_config::{TraceConfig, TraceConfigBufferConfig, TraceConfigDataSource},
        track_event::track_event_config::TrackEventConfig,
    },
};
use std::{
    error::Error,
    fs::File,
    io::Write,
    sync::{Arc, Mutex},
};

track_event_categories! {
    pub mod perfetto_te_ns {
        ( "cat1", "Test category 1", [ "tag1" ] ),
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    // 1. Initialize the SDK
    let producer_args = ProducerInitArgsBuilder::new().backends(Backends::IN_PROCESS);
    Producer::init(producer_args.build());
    TrackEvent::init();
    perfetto_te_ns::register()?;

    // 2. Configure the Session
    let session_config = {
        let writer = PbMsgWriter::new();
        let hb = HeapBuffer::new(writer.stream_writer());
        let mut msg = PbMsg::new(&writer).unwrap();
        {
            let mut cfg = TraceConfig { msg: &mut msg };
            cfg.set_buffers(|buf_cfg: &mut TraceConfigBufferConfig| {
                buf_cfg.set_size_kb(4096);
            });
            cfg.set_data_sources(|data_sources: &mut TraceConfigDataSource| {
                data_sources.set_config(|ds_cfg: &mut DataSourceConfig| {
                    ds_cfg.set_name("track_event");
                    ds_cfg.set_track_event_config(|te_cfg: &mut TrackEventConfig| {
                        te_cfg.set_enabled_categories("cat1");
                    });
                });
            });
        }
        msg.finalize();
        let cfg_size = writer.stream_writer().get_written_size();
        let mut cfg_buffer: Vec<u8> = vec![0u8; cfg_size];
        hb.copy_into(&mut cfg_buffer);
        cfg_buffer
    };

    let mut session = TracingSession::in_process()?;
    session.setup(&session_config);
    
    // CRITICAL: Start the session BEFORE registering tracks 
    // to ensure the track names are recorded in the trace file.
    session.start_blocking();
    println!("Tracing session started...");

    // 3. Define the Root Tracks
    // Use fixed strings for the registration to keep UUIDs stable.
    // You can change the displayed names later via events if needed.
    let root_track_1 = TrackEventTrack::register_named_track(
        "Workspace 1", // Internal ID Name
        999,           // Unique ID
        0              // Top-level
    )?;

    let root_track_2 = TrackEventTrack::register_named_track(
        "Workspace 2", // Internal ID Name
        2000,          // Unique ID
        0              // Top-level
    )?;

    // 4. Create sub-tracks
    let main_pipeline = TrackEventTrack::register_named_track(
        "Main Pipeline", 
        1000, 
        root_track_1.uuid()
    )?;

    let hw_monitor = TrackEventTrack::register_named_track(
        "Voltage Monitor", 
        2001, 
        root_track_2.uuid()
    )?;

    // 5. Emit events
    // Tip: If you want to change the name "Workspace 1" to something else,
    // just edit the string in the register_named_track call above.
    // If things disappear, make sure you didn't accidentally change the ID (999/2000).

    track_event_begin!("cat1", "Root Event 1", |ctx: &mut EventContext| {
        ctx.set_track(&root_track_1);
    });
    track_event_begin!("cat1", "Pipeline Work", |ctx: &mut EventContext| {
        ctx.set_track(&main_pipeline);
    });

    track_event_begin!("cat1", "Root Event 2", |ctx: &mut EventContext| {
        ctx.set_track(&root_track_2);
    });
    track_event_begin!("cat1", "HW Monitor Work", |ctx: &mut EventContext| {
        ctx.set_track(&hw_monitor);
    });

    std::thread::sleep(std::time::Duration::from_millis(150));

    track_event_end!("cat1", |ctx: &mut EventContext| { ctx.set_track(&hw_monitor); });
    track_event_end!("cat1", |ctx: &mut EventContext| { ctx.set_track(&root_track_2); });
    track_event_end!("cat1", |ctx: &mut EventContext| { ctx.set_track(&main_pipeline); });
    track_event_end!("cat1", |ctx: &mut EventContext| { ctx.set_track(&root_track_1); });

    // 6. Save Trace
    session.stop_blocking();
    let file = Arc::new(Mutex::new(File::create("trace.pftrace")?));
    let file_cloned = Arc::clone(&file);
    session.read_trace_blocking(move |data, _end| {
        let mut f = file_cloned.lock().unwrap();
        f.write_all(data).expect("Failed to write trace data");
    });
    file.lock().unwrap().flush()?;

    println!("Success! Trace saved to 'trace.pftrace'.");
    Ok(())
}
