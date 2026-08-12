use std::{
    collections::HashMap,
    io::ErrorKind::TimedOut,
    ptr::read,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Json,
    extract::{Path, State},
    routing::{get, post},
    serve,
};
use tokio::{
    net::TcpListener,
    sync::{
        RwLock, Semaphore,
        mpsc::{self},
    },
};
#[derive(Clone)]
struct AppState {
    sender: mpsc::Sender<Job>,
    next_job_id: Arc<AtomicU64>,
    jobs: Arc<RwLock<HashMap<u64, Job>>>,
    semaphore: Arc<Semaphore>,
}
const MAX_ATTEMPTS: u32 = 3;
#[tokio::main]
async fn main() {
    let (sender, mut receiver) = mpsc::channel::<Job>(10);

    let state = AppState {
        sender,
        next_job_id: Arc::new(AtomicU64::new(0)),
        jobs: Arc::new(RwLock::new(HashMap::new())),
        semaphore: Arc::new(Semaphore::new(2)),
    };

    let worker_state = state.clone();
    let app = axum::Router::new()
        .route("/health", get(health))
        .route("/jobs", post(create_job_req))
        .route("/jobs/{id}", get(job_status))
        .with_state(state);
    tokio::spawn(async move {
        while let Some(job) = receiver.recv().await {
            let permit = worker_state
                .semaphore
                .clone()
                .acquire_owned()
                .await
                .expect("Semaphore should not  be closed");
            let job_state = worker_state.clone();
            tokio::spawn(async move {
                let _permit = permit;

                println!("worker received job {}", job.id);

                println!("processing job {}", job.id);
                let duration = match &job.kind {
                    JobKind::Email => Duration::from_millis(500),
                    JobKind::ImageResize => Duration::from_secs(2),
                    JobKind::ReportGeneration => Duration::from_secs(6),
                };

                {
                    // Mark the job status to running and incrementing the attempt count

                    let mut jobs = job_state.jobs.write().await;

                    if let Some(stored_job) = jobs.get_mut(&job.id) {
                        stored_job.status = JobStatus::Running;
                        stored_job.attempt_count += 1;
                    }
                }
                let timed_out =
                    tokio::time::timeout(Duration::from_secs(5), tokio::time::sleep(duration))
                        .await
                        .is_err();
                let failure_message = if timed_out {
                    Some("Job timed out after 5 seconds")
                } else if job.pay_load == "fail" {
                    Some("Job failed due to invalid payload")
                } else {
                    None
                };

                let retry_duration: Option<Duration> = {
                    //this block for updating the job status to completed or failed and returning the retry duration if needed
                    let mut jobs = job_state.jobs.write().await;

                    let Some(stored_job) = jobs.get_mut(&job.id) else {
                        println!("job {} was missing from the store", job.id);
                        return;
                    };
                    // here we check if fail then we will retry the job if the attempt count is less than MAX_ATTEMPTS else we will mark the job as failed
                    if let Some(error_msg) = failure_message {
                        stored_job.error_message = Some(error_msg.to_string());

                        if stored_job.attempt_count < MAX_ATTEMPTS {
                            stored_job.status = JobStatus::Queued;
                            let retry_duration =
                                Duration::from_secs(2_u64.pow(stored_job.attempt_count - 1));
                            println!(
                                "job {} failed on attempt {}; retrying in {:?}",
                                job.id, stored_job.attempt_count, retry_duration
                            );
                            Some(retry_duration)
                        } else {
                            stored_job.status = JobStatus::Failed;
                            println!(
                                "job {} failed permanently after {} attempts",
                                job.id, stored_job.attempt_count
                            );
                            None
                        }
                    } else {
                        stored_job.status = JobStatus::Completed;
                        println!("completed job {}", job.id);
                        None
                    }
                };

                if let Some(retry_duration) = retry_duration {
                    let job_id = job.id;

                    drop(_permit);
                    tokio::time::sleep(retry_duration).await;

                    if job_state.sender.send(job).await.is_err() {
                        let mut jobs = job_state.jobs.write().await;

                        if let Some(stored_job) = jobs.get_mut(&job_id) {
                            stored_job.status = JobStatus::Failed;
                            stored_job.error_message = Some(
                                "Job could not be requeued because the worker stopped".to_string(),
                            );
                        }
                    }
                }
            });
        }
    });

    let listener = TcpListener::bind("0.0.0.0:3000").await.unwrap();
    serve(listener, app).await.unwrap();
}
async fn health() -> &'static str {
    "Healthy"
}
#[derive(Debug, Clone)]
enum JobKind {
    Email,
    ImageResize,
    ReportGeneration,
}

#[derive(Debug, serde::Serialize, Clone)]
#[serde(rename_all = "lowercase")]
enum JobStatus {
    Scheduled,
    Queued,
    Running,
    Failed,
    Completed,
}
#[derive(Debug, Clone)]
struct Job {
    id: u64,
    kind: JobKind,
    pay_load: String,
    status: JobStatus,
    error_message: Option<String>,
    attempt_count: u32,
}
#[derive(Debug, serde::Deserialize)]
struct CreateJobRequest {
    kind: String,
    payload: String,
    delay_seconds: Option<u64>,
}
#[derive(Debug, serde::Serialize)]
struct CreateJobResponse {
    id: u64,
    status: String,
}
#[derive(Debug, serde::Serialize)]
struct JobStatusResponse {
    id: u64,
    status: JobStatus,
    attempt_count: u32,
    error_message: Option<String>,
}

async fn create_job_req(
    State(state): State<AppState>,
    Json(request): Json<CreateJobRequest>,
) -> Result<Json<CreateJobResponse>, axum::http::StatusCode> {
    // let (sender, reciever) = oneshot::channel::<Job>();
    println!("Recieved request body: {request:#?}");
    let kind = match request.kind.as_str() {
        "email" => JobKind::Email,
        "image_resize" => JobKind::ImageResize,
        "report_generation" => JobKind::ReportGeneration,
        _ => {
            println!("Unknown job kind: {}", request.kind);
            return Err(axum::http::StatusCode::BAD_REQUEST);
        }
    };

    let id = state.next_job_id.fetch_add(1, Ordering::Relaxed);
    let delay_seconds = request.delay_seconds;
    let status = if delay_seconds.is_some() {
        JobStatus::Scheduled
    } else {
        JobStatus::Queued
    };
    let job = Job {
        id,
        kind,
        pay_load: request.payload,
        status: status,
        error_message: None,
        attempt_count: 0,
    };

    {
        let mut jobs = state.jobs.write().await;
        jobs.insert(id, job.clone());
    }

    if let Some(delay_seconds) = delay_seconds {
        let sender = state.sender.clone();
        tokio::spawn(async move {
            println!(
                "Scheduling job {} to run after {} seconds",
                id, delay_seconds
            );
            tokio::time::sleep(Duration::from_secs(delay_seconds)).await;
            if let Err(e) = sender.send(job).await {
                println!("Failed to send scheduled job {}: {}", id, e);
            }
        });
        Ok(Json(CreateJobResponse {
            id: id,
            status: "scheduled".to_string(),
        }))
    } else {
        state
            .sender
            .send(job)
            .await
            .map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
        Ok(Json(CreateJobResponse {
            id: id,
            status: "queued".to_string(),
        }))
    }
}
async fn job_status(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> Result<Json<JobStatusResponse>, axum::http::StatusCode> {
    let jobs = state.jobs.read().await;
    if let Some(job) = jobs.get(&id) {
        // println!("Sending Job Status as : {} ", job.status.clone() as u8);
        return Ok(Json(JobStatusResponse {
            id: job.id,
            status: job.status.clone(),
            attempt_count: job.attempt_count,
            error_message: job.error_message.clone(),
        }));
    }
    return Err(axum::http::StatusCode::NOT_FOUND);
}
