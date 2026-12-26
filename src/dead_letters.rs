use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    routing::get,
};
use serde::{Deserialize, Serialize};
use svod_kernel::{
    AppState,
    authz::caps,
    domain::access::AuthUser,
    error::{ApiResult, AppError},
    session::CurrentUser,
};
use utoipa::{IntoParams, OpenApi, ToSchema};
use uuid::Uuid;

use super::{JobStatus, PgJobQueue};

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct Filters {
    limit: Option<u16>,
    before_at: Option<String>,
    before_id: Option<Uuid>,
}

#[derive(Serialize, ToSchema)]
struct DeadLetter {
    id: Uuid,
    kind: String,
    attempts: i32,
    run_at: String,
    last_error: Option<String>,
    created_at: String,
}

impl From<JobStatus> for DeadLetter {
    fn from(job: JobStatus) -> Self {
        Self {
            id: job.id,
            kind: job.kind,
            attempts: job.attempts,
            run_at: job.run_at.to_string(),
            last_error: job.last_error,
            created_at: job.created_at.to_string(),
        }
    }
}

fn authorize(user: &AuthUser) -> ApiResult<()> {
    if user.is_guest() || user.uid().is_empty() {
        return Err(AppError::Unauthorized);
    }
    if !user.can(caps::ADMIN) {
        return Err(AppError::Forbidden);
    }
    Ok(())
}

fn queue(state: &AppState) -> ApiResult<std::sync::Arc<PgJobQueue>> {
    state
        .get::<PgJobQueue>()
        .ok_or_else(|| AppError::NotConfigured("PostgreSQL jobs are unavailable".into()))
}

#[utoipa::path(get, path = "/api/v1/jobs/dead-letters", operation_id = "listDeadLetters", tag = "Jobs", params(Filters),
    responses((status = 200, body = [DeadLetter]), (status = 400), (status = 401), (status = 403), (status = 503)))]
async fn list(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Query(filters): Query<Filters>,
) -> ApiResult<Json<Vec<DeadLetter>>> {
    authorize(&user)?;
    let cursor = match (filters.before_at.as_deref(), filters.before_id) {
        (None, None) => None,
        (Some(at), Some(id)) => Some((
            at.parse()
                .map_err(|_| AppError::BadRequest("Invalid before_at timestamp".into()))?,
            id,
        )),
        _ => {
            return Err(AppError::BadRequest(
                "before_at and before_id must be supplied together".into(),
            ));
        }
    };
    let limit = filters.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(AppError::BadRequest(
            "limit must be between 1 and 200".into(),
        ));
    }
    let items = queue(&state)?.failed_before(limit, cursor).await?;
    Ok(Json(items.into_iter().map(Into::into).collect()))
}

#[utoipa::path(post, path = "/api/v1/jobs/dead-letters/{id}/retry", operation_id = "retryDeadLetter", tag = "Jobs", params(("id" = Uuid, Path)),
    responses((status = 204), (status = 401), (status = 403), (status = 404), (status = 503)))]
async fn retry(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    authorize(&user)?;
    if !queue(&state)?.retry_failed(id).await? {
        return Err(AppError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(delete, path = "/api/v1/jobs/dead-letters/{id}", operation_id = "discardDeadLetter", tag = "Jobs", params(("id" = Uuid, Path)),
    responses((status = 204), (status = 401), (status = 403), (status = 404), (status = 503)))]
async fn discard(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    authorize(&user)?;
    if !queue(&state)?.discard_failed(id).await? {
        return Err(AppError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/jobs/dead-letters", get(list))
        .route("/jobs/dead-letters/{id}/retry", axum::routing::post(retry))
        .route("/jobs/dead-letters/{id}", axum::routing::delete(discard))
}

#[derive(OpenApi)]
#[openapi(paths(list, retry, discard), components(schemas(DeadLetter)))]
pub(super) struct Doc;
