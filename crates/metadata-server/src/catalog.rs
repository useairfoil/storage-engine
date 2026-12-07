use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use se_metadata::{
    CatalogConfigUpdate, CatalogId, Metadata,
    http::{CatalogPayload, ErrorBody, ErrorCode},
};

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("catalog not found")]
    NotFound,

    #[error("{0}")]
    Metadata(#[from] se_metadata::Error),
}

pub(crate) async fn create(
    State(metadata): State<Metadata>,
    Json(request): Json<CatalogPayload>,
) -> Result<impl IntoResponse, Error> {
    let id = CatalogId::new(request.id)?;

    metadata.create_catalog(id, request.config).await?;

    Ok(StatusCode::CREATED)
}

pub(crate) async fn get(
    State(metadata): State<Metadata>,
    Path(id): Path<String>,
) -> Result<Json<CatalogPayload>, Error> {
    let id = CatalogId::new(id)?;
    let config = metadata.get_catalog(&id).await?.ok_or(Error::NotFound)?;

    Ok(Json(CatalogPayload {
        id: id.to_string(),
        config,
    }))
}

pub(crate) async fn update(
    State(metadata): State<Metadata>,
    Path(id): Path<String>,
    Json(update): Json<CatalogConfigUpdate>,
) -> Result<StatusCode, Error> {
    let id = CatalogId::new(id)?;

    metadata.update_catalog(&id, update).await?;

    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn delete(
    State(metadata): State<Metadata>,
    Path(id): Path<String>,
) -> Result<StatusCode, Error> {
    let id = CatalogId::new(id)?;

    metadata.delete_catalog(&id).await?;

    Ok(StatusCode::NO_CONTENT)
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let (status, body) = match &self {
            Self::NotFound => (
                StatusCode::NOT_FOUND,
                ErrorBody {
                    code: ErrorCode::CatalogNotFound,
                    error: self.to_string(),
                },
            ),
            Self::Metadata(error) => {
                let (code, body) = ErrorBody::from_metadata_error(error);
                // PANIC: ErrorBody::from_metadata_error only returns valid HTTP status codes.
                let status = StatusCode::from_u16(code).expect("valid HTTP status code");
                (status, body)
            }
        };

        (status, Json(body)).into_response()
    }
}
