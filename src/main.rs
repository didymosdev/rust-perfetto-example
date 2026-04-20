use perfetto_sdk::{
    producer::*,
    tracing_session::TracingSession,
    track_event::*,
    track_event_begin, track_event_categories, track_event_end,
    track_event_instant, track_event_counter,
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
    pub mod my_categories {
        ( "essential", "Core app events", [ "core" ] ),
        ( "sensor", "Hardware sensor data", [ "hw" ] ),
    }
}
use my_categories as perfetto_te_ns;

fn main() -> Result<(), Box<dyn Error>> {
    // 1. Setup SDK
    let producer_args = ProducerInitArgsBuilder::new().backends(Backends::IN_PROCESS);
    Producer::init(producer_args.build());
    TrackEvent::init();
    perfetto_te_ns::register()?;

    // 2. Setup Session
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
                        te_cfg.set_enabled_categories("*"); // Enable all categories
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
    session.start_blocking();

    // 3. Setup Tracks
    let root = TrackEventTrack::register_named_track("Device Monitor", 1, 0)?;
    
    // Register a COUNTER track. This will show up as a graph in the UI.
    let battery_counter = TrackEventTrack::register_counter_track(
        "Battery Level (%)", 
        root.uuid() // Nest it under the Device Monitor
    )?;

    println!("Recording metrics...");

    track_event_begin!("essential", "Monitoring Loop", |ctx: &mut EventContext| {
        ctx.set_track(&root);
    });

    // 4. Simulate Counter and Instant Events
    let mut current_battery = 100;
    for i in 0..10 {
        // --- COUNTER EVENT ---
        // Records a numerical value at this specific point in time.
        track_event_counter!("sensor", |ctx: &mut EventContext| {
            ctx.set_track(&battery_counter);
            ctx.set_counter(TrackEventCounter::Int64(current_battery));
        });

        // --- INSTANT EVENT ---
        // Records a point-in-time occurrence.
        if current_battery == 95 {
            track_event_instant!("essential", "First Drop Detected", |ctx: &mut EventContext| {
                ctx.set_track(&root);
                // Adding Debug Arguments (Key-Value pairs visible in UI)
                ctx.add_debug_arg("iteration", TrackEventDebugArg::Uint64(i as u64));
                ctx.add_debug_arg("status", TrackEventDebugArg::String("OK"));
            });
        }

        if current_battery < 92 {
            track_event_instant!("essential", "⚠️ Low Battery Threshold", |ctx: &mut EventContext| {
                ctx.set_track(&root);
                ctx.add_debug_arg("priority", TrackEventDebugArg::String("HIGH"));
            });
        }

        current_battery -= 2;
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    track_event_end!("essential", |ctx: &mut EventContext| {
        ctx.set_track(&root);
    });

    // 5. Cleanup and Save
    session.stop_blocking();
    let file = Arc::new(Mutex::new(File::create("trace.pftrace")?));
    let file_cloned = Arc::clone(&file);
    session.read_trace_blocking(move |data, _end| {
        let mut f = file_cloned.lock().unwrap();
        f.write_all(data).expect("Failed to write trace data");
    });
    file.lock().unwrap().flush()?;

    println!("Done! Generated 'trace.pftrace' with Counters and Instant events.");
    Ok(())
}
