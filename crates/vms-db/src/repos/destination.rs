use sea_orm::{ActiveModelTrait, ActiveValue::Set, DatabaseConnection, EntityTrait, ModelTrait};
use uuid::Uuid;
use vms_core::VmsError;

use super::{db_err, decrypt_config, encrypt_config, now, preserve_masked_credentials};
use crate::{
    crypto::Crypto,
    entities::destination::{self, ActiveModel, DestinationType},
};

// -- Input types --

pub struct CreateDestination {
    pub name: String,
    pub description: Option<String>,
    pub dest_type: DestinationType,
    /// Adapter config with credential values in **plaintext**.
    /// The repo encrypts credential fields before storage.
    pub config: serde_json::Value,
    pub enabled: bool,
}

pub struct UpdateDestination {
    pub name: Option<String>,
    pub description: Option<Option<String>>,
    pub dest_type: Option<DestinationType>,
    /// Full config replacement. Credential fields should be in **plaintext**.
    pub config: Option<serde_json::Value>,
    pub enabled: Option<bool>,
}

/// The SFTP destination config key of the server's pinned host key.
pub const HOST_KEY_FIELD: &str = "host_key_sha256";

/// Keeps the pinned host key when an update leaves it out but still points
/// at the same host and port, so rebuilding the config from a form doesn't
/// silently drop the pin.
fn keep_host_key_pin(
    existing: &serde_json::Value,
    mut submitted: serde_json::Value,
) -> serde_json::Value {
    let same_server = ["host", "port"]
        .iter()
        .all(|k| existing.get(k) == submitted.get(k));
    if let (Some(pin), Some(map)) = (existing.get(HOST_KEY_FIELD), submitted.as_object_mut()) {
        if same_server && !map.contains_key(HOST_KEY_FIELD) {
            map.insert(HOST_KEY_FIELD.into(), pin.clone());
        }
    }
    submitted
}

// -- Repository --

#[derive(Clone)]
pub struct DestinationRepo {
    db: DatabaseConnection,
    crypto: Crypto,
}

/// Encryption context table name of this repo's credential fields.
pub const TABLE: &str = "destinations";

impl DestinationRepo {
    pub fn new(db: DatabaseConnection, crypto: Crypto) -> Self {
        Self { db, crypto }
    }

    pub async fn create(&self, input: CreateDestination) -> Result<destination::Model, VmsError> {
        let id = Uuid::new_v4();
        let config = encrypt_config(&self.crypto, TABLE, id, input.config)?;
        let ts = now();
        let model = ActiveModel {
            id: Set(id),
            name: Set(input.name),
            description: Set(input.description),
            dest_type: Set(input.dest_type),
            config: Set(config),
            enabled: Set(input.enabled),
            created_at: Set(ts),
            updated_at: Set(ts),
        };
        model.insert(&self.db).await.map_err(db_err)
    }

    /// Returns the row with credential fields in the config still **encrypted**.
    pub async fn get(&self, id: Uuid) -> Result<Option<destination::Model>, VmsError> {
        destination::Entity::find_by_id(id)
            .one(&self.db)
            .await
            .map_err(db_err)
    }

    /// Returns the row with credential fields **decrypted**, ready for adapter use.
    pub async fn get_decrypted(&self, id: Uuid) -> Result<Option<destination::Model>, VmsError> {
        let Some(mut dest) = self.get(id).await? else {
            return Ok(None);
        };
        dest.config = decrypt_config(&self.crypto, TABLE, id, dest.config)?;
        Ok(Some(dest))
    }

    pub async fn list(&self) -> Result<Vec<destination::Model>, VmsError> {
        destination::Entity::find()
            .all(&self.db)
            .await
            .map_err(db_err)
    }

    pub async fn update(
        &self,
        id: Uuid,
        input: UpdateDestination,
    ) -> Result<destination::Model, VmsError> {
        let dest = destination::Entity::find_by_id(id)
            .one(&self.db)
            .await
            .map_err(db_err)?
            .ok_or(VmsError::DestinationNotFound(id))?;

        let existing_config = dest.config.clone();
        let mut active: ActiveModel = dest.into();

        if let Some(v) = input.name {
            active.name = Set(v);
        }
        if let Some(v) = input.description {
            active.description = Set(v);
        }
        if let Some(v) = input.dest_type {
            active.dest_type = Set(v);
        }
        if let Some(cfg) = input.config {
            let cfg = preserve_masked_credentials(&existing_config, cfg);
            let cfg = keep_host_key_pin(&existing_config, cfg);
            active.config = Set(encrypt_config(&self.crypto, TABLE, id, cfg)?);
        }
        if let Some(v) = input.enabled {
            active.enabled = Set(v);
        }

        active.updated_at = Set(now());
        active.update(&self.db).await.map_err(db_err)
    }

    /// Pins `host_key_sha256` on an SFTP destination after its first
    /// successful upload, unless a pin was set meanwhile.
    pub async fn pin_host_key(&self, id: Uuid, fingerprint: &str) -> Result<bool, VmsError> {
        let Some(dest) = self.get(id).await? else {
            return Ok(false);
        };
        let mut config = dest.config.clone();
        let Some(map) = config.as_object_mut() else {
            return Ok(false);
        };
        if map
            .get(HOST_KEY_FIELD)
            .is_some_and(|v| v.as_str().is_some_and(|s| !s.is_empty()))
        {
            return Ok(false);
        }
        map.insert(HOST_KEY_FIELD.into(), fingerprint.into());
        let mut active: ActiveModel = dest.into();
        active.config = Set(config);
        active.updated_at = Set(now());
        active.update(&self.db).await.map_err(db_err)?;
        Ok(true)
    }

    pub async fn delete(&self, id: Uuid) -> Result<(), VmsError> {
        let dest = destination::Entity::find_by_id(id)
            .one(&self.db)
            .await
            .map_err(db_err)?
            .ok_or(VmsError::DestinationNotFound(id))?;
        dest.delete(&self.db).await.map_err(db_err)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migration::Migrator;
    use sea_orm_migration::MigratorTrait;

    async fn test_repo() -> DestinationRepo {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        DestinationRepo::new(db, Crypto::from_key([0u8; 32]))
    }

    #[tokio::test]
    async fn resubmitting_the_masked_value_keeps_the_real_password() {
        let repo = test_repo().await;
        let created = repo
            .create(CreateDestination {
                name: "test".into(),
                description: None,
                dest_type: DestinationType::Smb,
                config: serde_json::json!({"password": "s3cret"}),
                enabled: true,
            })
            .await
            .unwrap();

        // Simulates a client resubmitting the "***" the API masked the
        // password as on GET.
        repo.update(
            created.id,
            UpdateDestination {
                name: None,
                description: None,
                dest_type: None,
                config: Some(serde_json::json!({"password": "***"})),
                enabled: None,
            },
        )
        .await
        .unwrap();

        let after = repo.get_decrypted(created.id).await.unwrap().unwrap();
        assert_eq!(after.config["password"], "s3cret");
    }

    fn update_config(config: serde_json::Value) -> UpdateDestination {
        UpdateDestination {
            name: None,
            description: None,
            dest_type: None,
            config: Some(config),
            enabled: None,
        }
    }

    #[tokio::test]
    async fn the_host_key_is_pinned_once_and_kept_while_the_server_stays_the_same() {
        let repo = test_repo().await;
        let created = repo
            .create(CreateDestination {
                name: "sftp".into(),
                description: None,
                dest_type: DestinationType::Sftp,
                config: serde_json::json!({"host": "a", "port": 22, "private_key_passphrase": "pp"}),
                enabled: true,
            })
            .await
            .unwrap();
        assert_ne!(created.config["private_key_passphrase"], "pp");

        assert!(repo.pin_host_key(created.id, "SHA256:first").await.unwrap());
        assert!(!repo
            .pin_host_key(created.id, "SHA256:second")
            .await
            .unwrap());

        repo.update(
            created.id,
            update_config(serde_json::json!({"host": "a", "port": 22})),
        )
        .await
        .unwrap();
        let kept = repo.get(created.id).await.unwrap().unwrap();
        assert_eq!(kept.config[HOST_KEY_FIELD], "SHA256:first");

        repo.update(
            created.id,
            update_config(serde_json::json!({"host": "b", "port": 22})),
        )
        .await
        .unwrap();
        let moved = repo.get(created.id).await.unwrap().unwrap();
        assert!(moved.config.get(HOST_KEY_FIELD).is_none());
    }
}
