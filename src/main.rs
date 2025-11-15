use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::sync::mpsc;

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use tracing::{error, info};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
enum JobStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Job {
    id: String,
    payload: String, // 本当は enum や JSON でもOK
    status: JobStatus,
}

#[derive(Clone)]
struct AppState {
    jobs: Arc<RwLock<HashMap<String, Job>>>,
    job_tx: mpsc::Sender<String>, // job_id を送るだけのキュー
}

#[derive(Debug, Deserialize)]
struct CreateJobRequest {
    payload: String,
}

#[derive(Debug, Serialize)]
struct CreateJobResponse {
    id: String,
}

async fn create_job(
    State(state): State<AppState>,
    Json(req): Json<CreateJobRequest>,
) -> Json<CreateJobResponse> {
    let id = Uuid::new_v4().to_string();

    let job = Job {
        id: id.clone(),
        payload: req.payload,
        status: JobStatus::Queued,
    };

    {
        let mut jobs = state.jobs.write().unwrap();
        jobs.insert(id.clone(), job);
    }

    // キューに投入
    if let Err(e) = state.job_tx.send(id.clone()).await {
        error!("Failed to enqueue job: {e}")
    }

    Json(CreateJobResponse { id })
}

#[derive(Debug, Serialize)]
struct GetJobResponse {
    id: String,
    payload: String,
    status: JobStatus,
}

async fn get_job(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<GetJobResponse>, StatusCode> {
    let jobs = state.jobs.read().unwrap();
    jobs.get(&id)
        .map(|job| {
            Json(GetJobResponse {
                id: job.id.clone(),
                payload: job.payload.clone(),
                status: job.status,
            })
        })
        .ok_or(StatusCode::NOT_FOUND)
}

async fn worker_loop(
    state: AppState,
    job_rx: Arc<tokio::sync::Mutex<mpsc::Receiver<String>>>,
) {
    loop {
        let job_id = {
            let mut rx = job_rx.lock().await;
            rx.recv().await
        };
        let Some(job_id) = job_id else {
            break;
        };
        info!("Worker picked job: {job_id}");

        // Runningに更新
        {
            let mut jobs = state.jobs.write().unwrap();
            if let Some(job) = jobs.get_mut(&job_id) {
                job.status = JobStatus::Running
            }
        }

        // ダミーのジョブ処理(payloadをログに出して5秒寝る)
        let result = process_job(&state, &job_id).await;

        // ステータス更新
        {
            let mut jobs = state.jobs.write().unwrap();
            if let Some(job) = jobs.get_mut(&job_id) {
                job.status = if result.is_ok() {
                    JobStatus::Succeeded
                } else {
                    JobStatus::Failed
                };
            }
        }
    }
}

async fn process_job(
    state: &AppState,
    job_id: &str,
) -> anyhow::Result<()> {
    let payload = {
        let jobs = state.jobs.read().unwrap();
        jobs.get(job_id)
            .map(|j| j.payload.clone())
            .unwrap_or_default()
    };

    info!("start processing job {job_id} with payload = {payload}");

    // 重い処理の代わりにSleep
    tokio::time::sleep(Duration::from_secs(20)).await;

    info!("finished job {job_id}");
    Ok(())
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let (tx, rx) = mpsc::channel::<String>(100);

    let state = AppState {
        jobs: Arc::new(RwLock::new(HashMap::new())),
        job_tx: tx.clone(),
    };

    // ワーカーを何個か立てる
    let rx = Arc::new(tokio::sync::Mutex::new(rx));
    for i in 0..4 {
        let worker_state = state.clone();
        let worker_rx = Arc::clone(&rx);
        tokio::spawn(async move {
            info!("worker {i} started");
            worker_loop(worker_state, worker_rx).await;
        });
    }

    let app = Router::new()
        .route("/jobs", post(create_job))
        .route("/jobs/{id}", get(get_job))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000")
        .await
        .unwrap();
    info!("listening on 127.0.0.1:3000");

    axum::serve(listener, app).await.unwrap();
}
