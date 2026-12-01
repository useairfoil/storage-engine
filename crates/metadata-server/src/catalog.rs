use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use se_metadata::{CatalogConfig, CatalogConfigUpdate, CatalogId, Metadata};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
pub(crate) struct Catalog {
    id: String,

    #[serde(flatten)]
    config: CatalogConfig,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("catalog not found")]
    NotFound,

    #[error("{0}")]
    Metadata(#[from] se_metadata::Error),
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

pub(crate) async fn create(
    State(metadata): State<Metadata>,
    Json(request): Json<Catalog>,
) -> Result<impl IntoResponse, Error> {
    let id = CatalogId::new(request.id)?;

    metadata.create_catalog(id, request.config).await?;

    Ok(StatusCode::CREATED)
}

pub(crate) async fn get(
    State(metadata): State<Metadata>,
    Path(id): Path<String>,
) -> Result<Json<Catalog>, Error> {
    let id = CatalogId::new(id)?;
    let config = metadata.get_catalog(&id).await?.ok_or(Error::NotFound)?;

    Ok(Json(Catalog {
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
        let status = match &self {
            Self::Metadata(se_metadata::Error::TableNotResolved(_)) => StatusCode::NOT_FOUND,
            Self::Metadata(se_metadata::Error::Iceberg(error))
                if matches!(
                    error.kind(),
                    iceberg::ErrorKind::TableNotFound | iceberg::ErrorKind::NamespaceNotFound
                ) =>
            {
                StatusCode::NOT_FOUND
            }
            Self::Metadata(se_metadata::Error::Iceberg(error))
                if error.kind() == iceberg::ErrorKind::DataInvalid =>
            {
                StatusCode::BAD_REQUEST
            }
            Self::NotFound | Self::Metadata(se_metadata::Error::CatalogNotFound(_)) => {
                StatusCode::NOT_FOUND
            }
            Self::Metadata(se_metadata::Error::InvalidCatalogId(_))
            | Self::Metadata(se_metadata::Error::ReservedCatalogProperty(_))
            | Self::Metadata(se_metadata::Error::InvalidCheckpointInterval(_))
            | Self::Metadata(se_metadata::Error::InvalidTaskResult)
            | Self::Metadata(se_metadata::Error::InvalidPreparedCommit) => StatusCode::BAD_REQUEST,
            Self::Metadata(se_metadata::Error::CatalogProbeFailed(_))
            | Self::Metadata(se_metadata::Error::UnsupportedReconciliation) => {
                StatusCode::UNPROCESSABLE_ENTITY
            }
            Self::Metadata(se_metadata::Error::ReconciliationConflict) => {
                StatusCode::PRECONDITION_FAILED
            }
            Self::Metadata(se_metadata::Error::CatalogAlreadyExists(_)) => StatusCode::CONFLICT,
            Self::Metadata(se_metadata::Error::TaskFenced) => StatusCode::CONFLICT,
            Self::Metadata(se_metadata::Error::TableDeleting(_))
            | Self::Metadata(se_metadata::Error::TableHalted(_))
            | Self::Metadata(se_metadata::Error::TableUuidMismatch { .. })
            | Self::Metadata(se_metadata::Error::TableIdentMismatch { .. }) => StatusCode::CONFLICT,
            Self::Metadata(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };

        let error = if status == StatusCode::INTERNAL_SERVER_ERROR {
            // Backend errors can contain credentials or storage details.
            "internal server error".to_owned()
        } else {
            self.to_string()
        };

        (status, Json(ErrorBody { error })).into_response()
    }
}
