//! Why credentials could not be loaded.

/// Why the Binance credentials could not be loaded. It names the variable or
/// the file at fault, and never holds what either says.
#[derive(Debug, thiserror::Error)]
pub enum CredentialError {
    /// Neither the product's variable nor the plain one is set.
    #[error("{var} (or fallback) not set")]
    NotSet {
        /// The product's variable.
        var: String,
    },
    /// No HMAC secret is set, and the key type asks for one.
    #[error("{var} (or fallback) not set (required for HMAC)")]
    NoHmacSecret {
        /// The product's variable.
        var: String,
    },
    /// Neither a flag nor a variable says where the Ed25519 key is.
    #[error("Ed25519 key path required: --ed25519-key-file or {var} (or fallback)")]
    NoKeyPath {
        /// The product's variable.
        var: String,
    },
    /// The key type variable holds neither `hmac` nor `ed25519`.
    #[error("{var} (or fallback): expected hmac or ed25519")]
    UnknownKeyType {
        /// The product's variable.
        var: String,
    },
    /// A file could not be read.
    #[error("{file}: {source}")]
    Unreadable {
        /// The file, by its path or by the variable that holds the path.
        file: String,
        /// Why it could not be read.
        source: std::io::Error,
    },
    /// A key file is not one `key:secret` line.
    #[error("{file}: {fault}")]
    Malformed {
        /// The file, by its path.
        file: String,
        /// What is missing.
        fault: &'static str,
    },
    /// The file is not an Ed25519 private key in PEM.
    #[error("{file}: {reason}")]
    BadPem {
        /// The file, by its path or by the variable that holds the path.
        file: String,
        /// What the PEM parser found.
        reason: String,
    },
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::{
        Mutex,
        PoisonError,
    };

    use crate::{
        BinanceEnv,
        load_credentials_from_file,
        load_key_material_from_env,
    };

    /// Made up, and what no error may hold.
    const SECRET: &str = "madeup-secret-4f1c";

    /// Held by each test that sets credential variables.
    static ENV: Mutex<()> = Mutex::new(());

    /// The error as `{e}`, `{e:#}` and `{e:?}` show it.
    fn shown<T, E: std::fmt::Display + std::fmt::Debug>(result: Result<T, E>) -> String {
        let Err(e) = result else {
            panic!("loaded");
        };
        format!("{e}\n{e:#}\n{e:?}")
    }

    /// A file of this test's own holding `content`.
    fn holding(name: &str, content: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("tikr_{name}_{}", std::process::id()));
        std::fs::write(&path, content).unwrap();
        path
    }

    #[test]
    fn a_bad_key_file_is_named_and_not_quoted() {
        for content in [SECRET.to_string(), format!("{SECRET}:")] {
            let path = holding("bad_key_file", &content);
            let text = shown(load_credentials_from_file(&path));
            assert!(text.contains(path.to_str().unwrap()), "{text}");
            assert!(!text.contains(SECRET), "{text}");
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn a_bad_pem_is_not_quoted() {
        let pem = holding(
            "bad_pem",
            &format!("-----BEGIN PRIVATE KEY-----\n{SECRET}\n-----END PRIVATE KEY-----\n"),
        );
        let _env = ENV.lock().unwrap_or_else(PoisonError::into_inner);
        // SAFETY: the tests of the credential variables hold `ENV`.
        unsafe { std::env::set_var("TIKR_BINANCE_SPOT_KEY_TYPE", "ed25519") };
        let text = shown(load_key_material_from_env(
            BinanceEnv::SpotTestnet,
            Some(pem.as_path()),
        ));
        assert!(text.contains(pem.to_str().unwrap()), "{text}");
        assert!(!text.contains(SECRET), "{text}");
        assert!(!text.contains("venue rejected"), "{text}");
        // SAFETY: as above.
        unsafe { std::env::remove_var("TIKR_BINANCE_SPOT_KEY_TYPE") };
        std::fs::remove_file(pem).unwrap();
    }

    /// A secret put in the wrong variable is named by the variable only.
    #[test]
    fn a_value_in_the_wrong_variable_is_not_quoted() {
        let env = BinanceEnv::FuturesTestnet;
        let _env = ENV.lock().unwrap_or_else(PoisonError::into_inner);
        // SAFETY: as in `a_bad_pem_is_not_quoted`.
        unsafe { std::env::set_var("TIKR_BINANCE_FUTURES_KEY_TYPE", SECRET) };
        let text = shown(load_key_material_from_env(env, None));
        assert!(text.contains("TIKR_BINANCE_FUTURES_KEY_TYPE"), "{text}");
        assert!(!text.to_lowercase().contains(SECRET), "{text}");

        // SAFETY: as above.
        unsafe {
            std::env::set_var("TIKR_BINANCE_FUTURES_KEY_TYPE", "ed25519");
            std::env::set_var("TIKR_BINANCE_FUTURES_PRIVATE_KEY_PATH", SECRET);
        }
        let text = shown(load_key_material_from_env(env, None));
        assert!(
            text.contains("TIKR_BINANCE_FUTURES_PRIVATE_KEY_PATH"),
            "{text}"
        );
        assert!(!text.contains(SECRET), "{text}");
        // SAFETY: as above.
        unsafe {
            std::env::remove_var("TIKR_BINANCE_FUTURES_KEY_TYPE");
            std::env::remove_var("TIKR_BINANCE_FUTURES_PRIVATE_KEY_PATH");
        }
    }

    #[test]
    fn a_missing_variable_says_what_needs_it() {
        let env = BinanceEnv::SpotMainnet;
        let _env = ENV.lock().unwrap_or_else(PoisonError::into_inner);
        for (key_type, needed) in [
            ("hmac", "(required for HMAC)"),
            ("ed25519", "--ed25519-key-file"),
        ] {
            // SAFETY: as in `a_bad_pem_is_not_quoted`.
            unsafe {
                std::env::set_var("TIKR_BINANCE_SPOT_KEY_TYPE", key_type);
                for name in ["API_SECRET", "PRIVATE_KEY_PATH"] {
                    std::env::remove_var(format!("TIKR_BINANCE_SPOT_{name}"));
                    std::env::remove_var(format!("TIKR_BINANCE_{name}"));
                }
            }
            let text = shown(load_key_material_from_env(env, None));
            assert!(text.contains(needed), "{text}");
        }
        // SAFETY: as above.
        unsafe { std::env::remove_var("TIKR_BINANCE_SPOT_KEY_TYPE") };
    }
}
