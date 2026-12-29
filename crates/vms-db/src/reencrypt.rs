//! Rewrites stored secrets under the current key and format: legacy
//! `enc:v1:` values and values under a previous key.

use sea_orm::{ActiveModelTrait, DatabaseConnection, EntityTrait, Set, TransactionTrait};
use vms_core::VmsError;

use crate::crypto::Crypto;
use crate::entities::{camera, destination, setting, source};
use crate::repos::{self, CREDENTIAL_FIELDS};

/// Encryption context of an encrypted setting value.
pub fn setting_context(key: &str) -> String {
    format!("settings/{key}")
}

/// How many values were rewritten.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Reencrypted {
    pub cameras: usize,
    pub sources: usize,
    pub destinations: usize,
    pub settings: usize,
}

/// Re-encrypts every stale value in one transaction, so a failure leaves
/// the database as it was.
pub async fn reencrypt_all(
    db: &DatabaseConnection,
    crypto: &Crypto,
) -> Result<Reencrypted, VmsError> {
    let err = |e: sea_orm::DbErr| VmsError::Database(e.to_string());
    let tx = db.begin().await.map_err(err)?;
    let mut done = Reencrypted::default();

    for cam in camera::Entity::find().all(&tx).await.map_err(err)? {
        let Some(enc) = cam.password_enc.clone().filter(|v| crypto.is_stale(v)) else {
            continue;
        };
        let context = repos::camera::password_context(cam.id);
        let fresh = crypto.encrypt(&context, &crypto.decrypt(&context, &enc)?)?;
        let mut active: camera::ActiveModel = cam.into();
        active.password_enc = Set(Some(fresh));
        active.update(&tx).await.map_err(err)?;
        done.cameras += 1;
    }

    for src in source::Entity::find().all(&tx).await.map_err(err)? {
        if let Some(config) = refresh(crypto, repos::source::TABLE, src.id, &src.config)? {
            let mut active: source::ActiveModel = src.into();
            active.config = Set(config);
            active.update(&tx).await.map_err(err)?;
            done.sources += 1;
        }
    }

    for dest in destination::Entity::find().all(&tx).await.map_err(err)? {
        if let Some(config) = refresh(crypto, repos::destination::TABLE, dest.id, &dest.config)? {
            let mut active: destination::ActiveModel = dest.into();
            active.config = Set(config);
            active.update(&tx).await.map_err(err)?;
            done.destinations += 1;
        }
    }

    for row in setting::Entity::find().all(&tx).await.map_err(err)? {
        let Ok(serde_json::Value::String(enc)) = serde_json::from_str(&row.value) else {
            continue;
        };
        if !crypto.is_stale(&enc) {
            continue;
        }
        let context = setting_context(&row.key);
        let fresh = crypto.encrypt(&context, &crypto.decrypt(&context, &enc)?)?;
        let mut active: setting::ActiveModel = row.into();
        active.value = Set(serde_json::Value::String(fresh).to_string());
        active.update(&tx).await.map_err(err)?;
        done.settings += 1;
    }

    tx.commit().await.map_err(err)?;
    Ok(done)
}

/// The config with its stale credential fields re-encrypted, or `None`
/// when none was stale.
fn refresh(
    crypto: &Crypto,
    table: &str,
    id: uuid::Uuid,
    config: &serde_json::Value,
) -> Result<Option<serde_json::Value>, VmsError> {
    let Some(map) = config.as_object() else {
        return Ok(None);
    };
    let mut out = map.clone();
    let mut changed = false;
    for &field in CREDENTIAL_FIELDS {
        if let Some(serde_json::Value::String(enc)) = map.get(field) {
            if crypto.is_stale(enc) {
                let context = repos::credential_context(table, id, field);
                let fresh = crypto.encrypt(&context, &crypto.decrypt(&context, enc)?)?;
                out.insert(field.to_owned(), serde_json::Value::String(fresh));
                changed = true;
            }
        }
    }
    Ok(changed.then_some(serde_json::Value::Object(out)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::legacy_value;
    use crate::entities::destination::DestinationType;
    use crate::migration::Migrator;
    use crate::repos::destination::{CreateDestination, DestinationRepo};
    use crate::repos::SettingsRepo;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use sea_orm_migration::MigratorTrait;

    #[tokio::test]
    async fn legacy_values_and_values_under_a_previous_key_are_rewritten() {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        let old = Crypto::from_key([1u8; 32]);
        let created = DestinationRepo::new(db.clone(), old.clone())
            .create(CreateDestination {
                name: "nas".into(),
                description: None,
                dest_type: DestinationType::Smb,
                config: serde_json::json!({"password": "pw", "host": "nas"}),
                enabled: true,
            })
            .await
            .unwrap();
        let mut config = created.config.clone();
        config["token"] = legacy_value([1u8; 32], "tok").into();
        let mut active: destination::ActiveModel = created.clone().into();
        active.config = Set(config);
        active.update(&db).await.unwrap();
        SettingsRepo::new(db.clone())
            .upsert(
                "restream.credentials",
                legacy_value([1u8; 32], "{}").into(),
                false,
            )
            .await
            .unwrap();

        let new = Crypto::from_key([2u8; 32])
            .with_previous_b64(&[STANDARD.encode([1u8; 32])])
            .unwrap();
        let done = reencrypt_all(&db, &new).await.unwrap();
        assert_eq!(
            done,
            Reencrypted {
                destinations: 1,
                settings: 1,
                ..Default::default()
            }
        );
        assert_eq!(
            reencrypt_all(&db, &new).await.unwrap(),
            Reencrypted::default()
        );

        let only_new = Crypto::from_key([2u8; 32]);
        let dest = DestinationRepo::new(db.clone(), only_new.clone())
            .get_decrypted(created.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dest.config["password"], "pw");
        assert_eq!(dest.config["token"], "tok");
        assert_eq!(dest.config["host"], "nas");
        let row = SettingsRepo::new(db)
            .get("restream.credentials")
            .await
            .unwrap()
            .unwrap();
        let sealed: String = serde_json::from_str(&row.value).unwrap();
        assert_eq!(
            only_new
                .decrypt(&setting_context("restream.credentials"), &sealed)
                .unwrap(),
            "{}"
        );
    }

    #[tokio::test]
    async fn a_password_copied_to_another_destination_does_not_decrypt() {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        let repo = DestinationRepo::new(db.clone(), Crypto::from_key([3u8; 32]));
        let make = |name: &str| CreateDestination {
            name: name.into(),
            description: None,
            dest_type: DestinationType::Smb,
            config: serde_json::json!({"password": name}),
            enabled: true,
        };
        let a = repo.create(make("a")).await.unwrap();
        let b = repo.create(make("b")).await.unwrap();
        let mut active: destination::ActiveModel = b.clone().into();
        active.config = Set(a.config.clone());
        active.update(&db).await.unwrap();
        assert!(repo.get_decrypted(b.id).await.is_err());
        assert_eq!(
            repo.get_decrypted(a.id).await.unwrap().unwrap().config["password"],
            "a"
        );
    }
}
