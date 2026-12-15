use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

const KEYRING_SERVICE: &str = "com.ctt-forex.desktop";
const KEYRING_USER: &str = "oanda-credentials";

/// OANDA credentials entered by the user. The access token is never written to
/// the project directory; persistent storage is delegated to the OS keyring.
#[derive(Clone, Serialize, Deserialize)]
pub struct OandaCredentials {
    pub account_id: String,
    pub access_token: String,
    pub environment: String,
}

impl OandaCredentials {
    pub fn validate(&self) -> Result<()> {
        anyhow::ensure!(!self.account_id.trim().is_empty(), "OANDA account ID is required");
        anyhow::ensure!(!self.access_token.trim().is_empty(), "OANDA access token is required");
        anyhow::ensure!(
            self.environment == "practice" || self.environment == "live",
            "Environment must be Practice or Live"
        );
        Ok(())
    }
}

#[cfg(feature="desktop-keyring")]
pub fn load() -> Result<Option<OandaCredentials>> {
    let entry = keyring::Entry::new(KEYRING_SERVICE, KEYRING_USER)
        .context("Could not access the operating-system credential store")?;
    match entry.get_password() {
        Ok(raw) => {
            let credentials = serde_json::from_str::<OandaCredentials>(&raw)
                .context("Saved OANDA credentials are invalid; clear them and enter them again")?;
            credentials.validate()?;
            Ok(Some(credentials))
        }
        Err(keyring::Error::NoEntry) => Ok(None),
        Err(error) => Err(error).context("Could not read OANDA credentials from the operating-system keyring"),
    }
}

#[cfg(feature="desktop-keyring")]
pub fn save(credentials: &OandaCredentials) -> Result<()> {
    credentials.validate()?;
    let raw = serde_json::to_string(credentials)?;
    let entry = keyring::Entry::new(KEYRING_SERVICE, KEYRING_USER)
        .context("Could not access the operating-system credential store")?;
    entry.set_password(&raw)
        .context("Could not save credentials in the operating-system keyring")
}

#[cfg(feature="desktop-keyring")]
pub fn clear() -> Result<()> {
    let entry = keyring::Entry::new(KEYRING_SERVICE, KEYRING_USER)
        .context("Could not access the operating-system credential store")?;
    match entry.delete_credential() {
        Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
        Err(error) => Err(error).context("Could not remove saved OANDA credentials from the operating-system keyring"),
    }
}

#[cfg(not(feature="desktop-keyring"))]
pub fn load() -> Result<Option<OandaCredentials>> { Ok(None) }
#[cfg(not(feature="desktop-keyring"))]
pub fn save(_credentials: &OandaCredentials) -> Result<()> { Ok(()) }
#[cfg(not(feature="desktop-keyring"))]
pub fn clear() -> Result<()> { Ok(()) }
