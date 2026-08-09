use std::time::Duration;

use axum::{
    Json,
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

#[tokio::main]
async fn main() {
    let app = axum::Router::new()
        .route("/health", get(health))
        .route("/jobs", post(create_job_req));
    let job = Job {
        id: 1,
        kind: JobKind::Email,
        pay_load: "Hello".to_string(),
        status: JobStatus::Queued,
    };
    let job2 = Job {
        id: 2,
        kind: JobKind::ImageResize,
        pay_load: "Hello".to_string(),
        status: JobStatus::Queued,
    };
    let job3 = Job {
        id: 3,
        kind: JobKind::ReportGeneration,
        pay_load: "Hello".to_string(),
        status: JobStatus::Queued,
    };
    // println!("{job:#?}");
    let (sender, mut receiver) = mpsc::channel::<Job>(10);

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
    sender.send(job).await.unwrap();
    sender.send(job2).await.unwrap();
    sender.send(job3).await.unwrap();

    // sender.send(Job { id: 2 ,... }).await.unwrap();
    // if let Some(job) = receiver.recv().await {
    //     println!("worker received job: \n {job:#?}");
    // }
    //
    //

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

async fn create_job_req(Json(request): Json<CreateJobRequest>) {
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
    let job = Job {
        id: 4, // temporary
        kind,
        pay_load: request.payload,
        status: JobStatus::Queued,
    };
}
