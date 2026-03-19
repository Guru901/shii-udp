use cpal::FromSample;
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::net::UdpSocket;

pub const PREBUFFER_SAMPLES: usize = 19200; // 400ms at 48kHz
pub const CHUNK_SIZE: usize = 960;

pub async fn receiver() {
    let socket = UdpSocket::bind("0.0.0.0:4242").await.unwrap();
    println!("Listening on :4242...");

    let mut buf = vec![0u8; 2048];
    let playback_buf: Arc<Mutex<VecDeque<i16>>> = Arc::new(Mutex::new(VecDeque::new()));

    let host = cpal::default_host();
    let device = host.default_output_device().expect("no output device");
    let config = device.default_output_config().unwrap();

    println!(
        "Playing at {} Hz, {} channels",
        config.sample_rate(),
        config.channels()
    );

    // Clone *before* the match so each arm gets its own Arc
    let reader_f32 = playback_buf.clone();
    let reader_i16 = playback_buf.clone();

    let cpal_stream = match config.sample_format() {
        cpal::SampleFormat::F32 => device.build_output_stream(
            &config.into(),
            move |output: &mut [f32], _: &_| {
                let mut buf = reader_f32.lock().unwrap();
                if buf.len() < PREBUFFER_SAMPLES {
                    output.fill(0.0);
                    return;
                }
                for sample in output.iter_mut() {
                    *sample = buf.pop_front().map(|s| f32::from_sample_(s)).unwrap_or(0.0);
                }
            },
            |err| eprintln!("output error: {err}"),
            None,
        ),
        cpal::SampleFormat::I16 => device.build_output_stream(
            &config.into(),
            move |output: &mut [i16], _: &_| {
                let mut buf = reader_i16.lock().unwrap();
                if buf.len() < PREBUFFER_SAMPLES {
                    output.fill(0);
                    return;
                }
                for sample in output.iter_mut() {
                    *sample = buf.pop_front().unwrap_or(0);
                }
            },
            |err| eprintln!("output error: {err}"),
            None,
        ),
        fmt => panic!("unsupported sample format: {fmt:?}"),
    }
    .unwrap();

    cpal_stream.play().unwrap();

    println!("Waiting for audio packets...");
    loop {
        let (len, addr) = socket.recv_from(&mut buf).await.unwrap();

        let header_size = 4;
        if len <= header_size {
            eprintln!("Packet from {addr} too short ({len} bytes), skipping");
            continue;
        }

        let audio_bytes = &buf[header_size..len];
        let mut pb = playback_buf.lock().unwrap();
        for chunk in audio_bytes.chunks_exact(2) {
            let sample = i16::from_le_bytes([chunk[0], chunk[1]]);
            pb.push_back(sample);
        }
    }
}
