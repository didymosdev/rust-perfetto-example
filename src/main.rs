use perfetto_sdk::{
    heap_buffer::HeapBuffer,
    pb_msg::{PbMsg, PbMsgWriter},
    producer::*,
    protos::config::{
        data_source_config::DataSourceConfig,
        trace_config::{TraceConfig, TraceConfigBufferConfig, TraceConfigDataSource},
        track_event::track_event_config::TrackEventConfig,
    },
    protos::trace::track_event::{
        process_descriptor::ProcessDescriptorFieldNumber,
        track_descriptor::TrackDescriptorFieldNumber,
    },
    tracing_session::TracingSession,
    track_event::*,
    track_event_begin, track_event_categories, track_event_end, track_event_instant,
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
    // 1. Initialize the SDK in In-Process mode
    let producer_args = ProducerInitArgsBuilder::new().backends(Backends::IN_PROCESS);
    Producer::init(producer_args.build());
    TrackEvent::init();
    perfetto_te_ns::register()?;

    // 2. Configure the Tracing Session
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

    // 3. Start the session
    session.start_blocking();
    println!("Tracing session started...");

    // 4. Rename the Process Track
    // We emit the descriptor multiple times to ensure it "wins" over the default.
    for _ in 0..3 {
        track_event_instant!("cat1", "Rename Process", |ctx: &mut EventContext| {
            ctx.set_proto_track(&TrackEventProtoTrack {
                uuid: TrackEventTrack::process_track_uuid(),
                fields: &[
                    TrackEventProtoField::Cstr(
                        TrackDescriptorFieldNumber::Name as u32,
                        "Perfetto Rust Workspace",
                    ),
                    TrackEventProtoField::Nested(
                        TrackDescriptorFieldNumber::Process as u32,
                        &[
                            TrackEventProtoField::Cstr(
                                ProcessDescriptorFieldNumber::ProcessName as u32,
                                "Perfetto Rust Workspace",
                            ),
                            TrackEventProtoField::Cstr(
                                ProcessDescriptorFieldNumber::Cmdline as u32,
                                "perfetto-rust-app",
                            ),
                        ],
                    ),
                ],
            });
            // Ensure this packet is flushed immediately
            ctx.set_flush();
        });
    }

    // 5. Create Track Hierarchy and Emit Events
    let parent_track = TrackEventTrack::register_named_track(
        "Main Pipeline",
        0,
        TrackEventTrack::process_track_uuid(),
    )?;

    let worker_a = TrackEventTrack::register_named_track("Worker A", 1, parent_track.uuid())?;
    let worker_b = TrackEventTrack::register_named_track("Worker B", 2, parent_track.uuid())?;

    track_event_begin!("cat1", "Pipeline Start", |ctx: &mut EventContext| {
        ctx.set_track(&parent_track);
    });

    track_event_begin!("cat1", "Task A", |ctx: &mut EventContext| {
        ctx.set_track(&worker_a);
    });
    std::thread::sleep(std::time::Duration::from_millis(100));
    track_event_end!("cat1", |ctx: &mut EventContext| {
        ctx.set_track(&worker_a);
    });

    track_event_begin!("cat1", "Task B", |ctx: &mut EventContext| {
        ctx.set_track(&worker_b);
    });
    std::thread::sleep(std::time::Duration::from_millis(150));
    track_event_end!("cat1", |ctx: &mut EventContext| {
        ctx.set_track(&worker_b);
    });

    track_event_end!("cat1", |ctx: &mut EventContext| {
        ctx.set_track(&parent_track);
    });

    // 6. Stop and Save Trace
    println!("Stopping session and saving trace...");
    session.stop_blocking();

    let file = Arc::new(Mutex::new(File::create("trace.pftrace")?));
    let file_cloned = Arc::clone(&file);
    session.read_trace_blocking(move |data, _end| {
        let mut f = file_cloned.lock().unwrap();
        f.write_all(data).expect("Failed to write trace data");
    });
    file.lock().unwrap().flush()?;

    println!("Success! Trace saved to 'trace.pftrace'.");
    println!("To view it: Open https://ui.perfetto.dev/ and upload 'trace.pftrace'.");

    Ok(())
}
