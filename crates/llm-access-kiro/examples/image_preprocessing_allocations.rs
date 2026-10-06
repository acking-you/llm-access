//! Reproducible warm-cache allocation/time probe for image request preflight.
//! Run with `cargo run -p llm-access-kiro --release --example
//! image_preprocessing_allocations`.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::Instant,
};

use base64::Engine as _;
use llm_access_kiro::anthropic::{
    image_preprocessing::normalize_request_async, types::MessagesRequest,
};
use serde_json::json;
use sha2::{Digest, Sha256};

struct CountedAllocator;
static COUNT: AtomicBool = AtomicBool::new(false);
static BYTES: AtomicU64 = AtomicU64::new(0);
static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

fn record(bytes: usize) {
    if COUNT.load(Ordering::Relaxed) {
        BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
    }
}

// SAFETY: Every allocation operation delegates unchanged to the system
// allocator; counters do not allocate or access the returned storage.
unsafe impl GlobalAlloc for CountedAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        // SAFETY: The caller's valid allocation layout is forwarded unchanged.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        // SAFETY: The caller's valid allocation layout is forwarded unchanged.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: All pointers originate from System, with the caller's original
        // layout.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(size);
        // SAFETY: The System pointer, matching layout and valid new size are unchanged.
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: CountedAllocator = CountedAllocator;

fn fixture(width: u32, height: u32) -> MessagesRequest {
    let mut seed = 42u32;
    let pixels = image::RgbImage::from_fn(width, height, |_, _| {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        let bytes = seed.to_le_bytes();
        image::Rgb([bytes[0], bytes[1], bytes[2]])
    });
    let mut encoded = Vec::new();
    image::codecs::jpeg::JpegEncoder::new_with_quality(&mut encoded, 85)
        .encode_image(&pixels)
        .expect("fixture JPEG");
    let block = json!({"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":base64::engine::general_purpose::STANDARD.encode(encoded)}});
    serde_json::from_value(json!({"model":"claude-sonnet-4-6","max_tokens":32,"messages":[
        {"role":"user","content":[block]}, {"role":"assistant","content":"OK"},
        {"role":"user","content":[block]}, {"role":"assistant","content":"OK"},
        {"role":"user","content":[block]}
    ]}))
    .expect("fixture request")
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    const ITERATIONS: u64 = 12;
    for (name, width, height) in [("within_limit", 1000, 750), ("resize_cached", 2400, 1200)] {
        let request = fixture(width, height);
        for _ in 0..3 {
            black_box(normalize_request_async(&request).await.expect("warm up"));
        }
        let normalized = normalize_request_async(&request).await.expect("output");
        let output_sha256 = hex::encode(Sha256::digest(
            serde_json::to_vec(&normalized.request).expect("output JSON"),
        ));
        drop(normalized);
        BYTES.store(0, Ordering::Relaxed);
        ALLOCATIONS.store(0, Ordering::Relaxed);
        let start = Instant::now();
        COUNT.store(true, Ordering::Relaxed);
        for _ in 0..ITERATIONS {
            black_box(normalize_request_async(&request).await.expect("normalize"));
        }
        COUNT.store(false, Ordering::Relaxed);
        let elapsed = start.elapsed();
        println!(
            "{}",
            json!({"case":name,"iterations":ITERATIONS,
                "allocated_bytes_per_request":BYTES.load(Ordering::Relaxed)/ITERATIONS,
                "allocations_per_request":ALLOCATIONS.load(Ordering::Relaxed)/ITERATIONS,
                "microseconds_per_request":elapsed.as_micros()/u128::from(ITERATIONS),
                "normalized_request_sha256":output_sha256})
        );
    }
}
