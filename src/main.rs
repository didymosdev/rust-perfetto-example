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

// Define multiple categories
track_event_categories! {
    pub mod my_categories {
        ( "essential", "Critical path events", [ "core" ] ),
        ( "verbose", "Detailed debug information", [ "debug" ] ),
        ( "hardware", "Hardware-specific events", [ "hw" ] ),
    }
}

// The macros look for a module named 'perfetto_te_ns' by default
use my_categories as perfetto_te_ns;

fn main() -> Result<(), Box<dyn Error>> {
    let producer_args = ProducerInitArgsBuilder::new().backends(Backends::IN_PROCESS);
    Producer::init(producer_args.build());
    TrackEvent::init();
    perfetto_te_ns::register()?; 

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
                        // ENABLE only these two
                        te_cfg.set_enabled_categories("essential");
                        te_cfg.set_enabled_categories("hardware");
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

    let root = TrackEventTrack::register_named_track("My Workspace", 1, 0)?;

    // 1. Recorded
    track_event_begin!("essential", "Core Task", |ctx: &mut EventContext| {
        ctx.set_track(&root);
    });

    // 2. Filtered out (not in config)
    track_event_begin!("verbose", "Hidden Debug Detail", |ctx: &mut EventContext| {
        ctx.set_track(&root);
    });
    track_event_end!("verbose", |ctx: &mut EventContext| { ctx.set_track(&root); });

    // 3. Recorded
    track_event_begin!("hardware", "Read Sensor", |ctx: &mut EventContext| {
        ctx.set_track(&root);
    });
    track_event_end!("hardware", |ctx: &mut EventContext| { ctx.set_track(&root); });

    track_event_end!("essential", |ctx: &mut EventContext| { ctx.set_track(&root); });

    session.stop_blocking();
    let file = Arc::new(Mutex::new(File::create("trace.pftrace")?));
    let file_cloned = Arc::clone(&file);
    session.read_trace_blocking(move |data, _end| {
        let mut f = file_cloned.lock().unwrap();
        f.write_all(data).expect("Failed to write trace data");
    });
    file.lock().unwrap().flush()?;

    println!("Trace saved! 'verbose' events were automatically filtered out.");
    Ok(())
}
