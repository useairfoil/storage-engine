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
        let (status, code) = match &self {
            Self::Metadata(se_metadata::Error::TableNotResolved(_)) => {
                (StatusCode::NOT_FOUND, ErrorCode::TableNotResolved)
            }
            Self::Metadata(se_metadata::Error::Iceberg(error))
                if matches!(
                    error.kind(),
                    iceberg::ErrorKind::TableNotFound | iceberg::ErrorKind::NamespaceNotFound
                ) =>
            {
                (StatusCode::NOT_FOUND, ErrorCode::TableNotFound)
            }
            Self::Metadata(se_metadata::Error::Iceberg(error))
                if error.kind() == iceberg::ErrorKind::DataInvalid =>
            {
                (StatusCode::BAD_REQUEST, ErrorCode::InvalidRequest)
            }
            Self::NotFound | Self::Metadata(se_metadata::Error::CatalogNotFound(_)) => {
                (StatusCode::NOT_FOUND, ErrorCode::CatalogNotFound)
            }
            Self::Metadata(se_metadata::Error::InvalidCatalogId(_)) => {
                (StatusCode::BAD_REQUEST, ErrorCode::InvalidCatalogId)
            }
            Self::Metadata(se_metadata::Error::ReservedCatalogProperty(_)) => {
                (StatusCode::BAD_REQUEST, ErrorCode::ReservedCatalogProperty)
            }
            Self::Metadata(se_metadata::Error::InvalidCheckpointInterval(_)) => (
                StatusCode::BAD_REQUEST,
                ErrorCode::InvalidCheckpointInterval,
            ),
            Self::Metadata(se_metadata::Error::InvalidTaskResult) => {
                (StatusCode::BAD_REQUEST, ErrorCode::InvalidTaskResult)
            }
            Self::Metadata(se_metadata::Error::InvalidPreparedCommit) => {
                (StatusCode::BAD_REQUEST, ErrorCode::InvalidPreparedCommit)
            }
            Self::Metadata(se_metadata::Error::CatalogProbeFailed(_)) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                ErrorCode::CatalogProbeFailed,
            ),
            Self::Metadata(se_metadata::Error::UnsupportedReconciliation) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                ErrorCode::UnsupportedReconciliation,
            ),
            Self::Metadata(se_metadata::Error::ReconciliationConflict) => (
                StatusCode::PRECONDITION_FAILED,
                ErrorCode::ReconciliationConflict,
            ),
            Self::Metadata(se_metadata::Error::CatalogAlreadyExists(_)) => {
                (StatusCode::CONFLICT, ErrorCode::CatalogAlreadyExists)
            }
            Self::Metadata(se_metadata::Error::TaskFenced) => {
                (StatusCode::CONFLICT, ErrorCode::TaskFenced)
            }
            Self::Metadata(se_metadata::Error::TableDeleting(_)) => {
                (StatusCode::CONFLICT, ErrorCode::TableDeleting)
            }
            Self::Metadata(se_metadata::Error::TableHalted(_)) => {
                (StatusCode::CONFLICT, ErrorCode::TableHalted)
            }
            Self::Metadata(se_metadata::Error::TableUuidMismatch { .. }) => {
                (StatusCode::CONFLICT, ErrorCode::TableUuidMismatch)
            }
            Self::Metadata(se_metadata::Error::TableIdentMismatch { .. }) => {
                (StatusCode::CONFLICT, ErrorCode::TableIdentMismatch)
            }
            Self::Metadata(_) => (StatusCode::INTERNAL_SERVER_ERROR, ErrorCode::InternalError),
        };

        let error = if status == StatusCode::INTERNAL_SERVER_ERROR {
            // Backend errors can contain credentials or storage details.
            "internal server error".to_owned()
        } else {
            self.to_string()
        };

        (status, Json(ErrorBody { code, error })).into_response()
    }
}
