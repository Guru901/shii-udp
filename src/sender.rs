use cpal::Sample;
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use tokio::net::UdpSocket;

const SERVER_ADDR: &str = "127.0.0.1:4242";
pub const PREBUFFER_SAMPLES: usize = 19200; // 400ms at 48kHz
pub const CHUNK_SIZE: usize = 960;

pub async fn sender() {
    let socket = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    if socket.connect(SERVER_ADDR).await.is_err() {
        eprintln!("Failed to connect to server.");
        return;
    }

    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(100);

    let host = cpal::default_host();
    let device = host.default_input_device().expect("no input device found");
    let config = device.default_input_config().unwrap();

    println!(
        "Capturing audio at {} Hz, {} channels",
        config.sample_rate(),
        config.channels()
    );

    let stream = match config.sample_format() {
        cpal::SampleFormat::F32 => device.build_input_stream(
            &config.into(),
            move |data: &[f32], _: &_| {
                let bytes: Vec<u8> = data
                    .iter()
                    .flat_map(|&s| {
                        let s: i16 = i16::from_sample(s);
                        s.to_le_bytes()
                    })
                    .collect();
                let _ = tx.try_send(bytes);
            },
            |err| eprintln!("stream error: {err}"),
            None,
        ),
        cpal::SampleFormat::I16 => {
            let tx = tx.clone();
            device.build_input_stream(
                &config.into(),
                move |data: &[i16], _: &_| {
                    let bytes: Vec<u8> = data.iter().flat_map(|&s| s.to_le_bytes()).collect();
                    let _ = tx.try_send(bytes);
                },
                |err| eprintln!("stream error: {err}"),
                None,
            )
        }
        fmt => panic!("unsupported sample format: {fmt:?}"),
    }
    .unwrap();

    stream.play().unwrap();

    let mut accumulator: Vec<u8> = Vec::new();
    let mut seq: u32 = 0;

    loop {
        // Fix: use if-let instead of is_none + unwrap
        let Some(audio_bytes) = rx.recv().await else {
            eprintln!("Audio channel closed.");
            break;
        };

        accumulator.extend_from_slice(&audio_bytes);

        while accumulator.len() >= CHUNK_SIZE * 2 {
            let chunk: Vec<u8> = accumulator.drain(..CHUNK_SIZE * 2).collect();
            let mut packet = seq.to_be_bytes().to_vec();
            packet.extend_from_slice(&chunk);

            // Fix: propagate send failure to outer loop
            if socket.send(&packet).await.is_err() {
                eprintln!("Failed to send packet, server may have disconnected.");
                return; // exit the whole function cleanly
            }

            seq = seq.wrapping_add(1); // bonus: avoid panic on overflow
        }
    }
}
