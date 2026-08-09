use std::{
    clone,
    sync::{Arc, atomic::AtomicU64},
    time::Duration,
};

use axum::{
    Json,
    extract::State,
    routing::{get, post},
    serve,
};
use tokio::{
    net::TcpListener,
    sync::{
        mpsc::{self, Receiver},
        oneshot,
    },
};
#[derive(Clone)]
struct AppState {
    sender: mpsc::Sender<Job>,
    next_job_id: Arc<AtomicU64>,
}
#[tokio::main]
async fn main() {
    let (sender, mut receiver) = mpsc::channel::<Job>(10);

    let state = AppState {
        sender,
        next_job_id: Arc::new(AtomicU64::new(0)),
    };
    let app = axum::Router::new()
        .route("/health", get(health))
        .route("/jobs", post(create_job_req))
        .with_state(state);

    tokio::spawn(async move {
        while let Some(job) = receiver.recv().await {
            println!("worker received job {}", job.id);

            println!("processing job {}", job.id);
            let duration = match &job.kind {
                JobKind::Email => Duration::from_millis(500),
                JobKind::ImageResize => Duration::from_secs(2),
                JobKind::ReportGeneration => Duration::from_secs(4),
            };
            tokio::time::sleep(duration).await;
            println!("completed job {}", job.id);
        }
    });

    let listener = TcpListener::bind("0.0.0.0:3000").await.unwrap();
    serve(listener, app).await;
}
async fn health() -> &'static str {
    "Healthy"
}
#[derive(Debug)]
enum JobKind {
    Email,
    ImageResize,
    ReportGeneration,
}
#[derive(Debug)]
enum JobStatus {
    Queued,
    Running,
    Failed,
    Completed,
}
#[derive(Debug)]
struct Job {
    id: u64,
    kind: JobKind,
    pay_load: String,
    status: JobStatus,
}
#[derive(Debug, serde::Deserialize)]
struct CreateJobRequest {
    kind: String,
    payload: String,
}
#[derive(Debug, serde::Deserialize)]
struct CreateJobResponse {
    id: String,
    status: String,
}

async fn create_job_req(State(state): State<AppState>, Json(request): Json<CreateJobRequest>) {
    // let (sender, reciever) = oneshot::channel::<Job>();
    println!("{request:#?}");
    let kind = match request.kind.as_str() {
        "email" => JobKind::Email,
        "image_resize" => JobKind::ImageResize,
        _ => {
            println!("Unknown job kind: {}", request.kind);
            return;
        }
    };

    let id = state
        .next_job_id
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let job = Job {
        id: id, // temporary
        kind,
        pay_load: request.payload,
        status: JobStatus::Queued,
    };
    state.sender.send(job).await.unwrap();
}
