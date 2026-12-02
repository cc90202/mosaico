//! The isolated environment of one black-box test: its database, its store directory and the
//! working directory of its daemons.

use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};

use mosaicod_store::testing::Store;
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use url::Url;

/// The variable `#[sqlx::test]` reads the URL of the database server from.
const SERVER_URL_VAR: &str = "DATABASE_URL";

/// The daemon's variables that select its database and its store.
const DAEMON_VARS: [&str; 4] = [
    "MOSAICOD_DB_URL",
    "MOSAICOD_DB_USER",
    "MOSAICOD_STORE_ENDPOINT",
    "MOSAICOD_STORE_BUCKET",
];

/// The libpq variables that sqlx reads next to a database URL and that say how to reach the
/// server. The daemon gets the ones of the test process, so it reads its URL as the test did.
const CONNECTION_VARS: [&str; 9] = [
    "PGHOSTADDR",
    "PGHOST",
    "PGPORT",
    "PGSSLMODE",
    "PGSSLROOTCERT",
    "PGSSLCERT",
    "PGSSLKEY",
    "PGAPPNAME",
    "PGOPTIONS",
];

/// The variables of [`CONNECTION_VARS`] that hold a certificate or a key: the path of a file,
/// or the PEM text itself.
const CERTIFICATE_VARS: [&str; 3] = ["PGSSLROOTCERT", "PGSSLCERT", "PGSSLKEY"];

/// The parameters of a database URL that hold the path of a certificate or of a key.
const CERTIFICATE_PARAMS: [&str; 7] = [
    "sslrootcert",
    "ssl-root-cert",
    "ssl-ca",
    "sslcert",
    "ssl-cert",
    "sslkey",
    "ssl-key",
];

/// The parameters of a database URL that name the database or hold the credentials.
const REPLACED_PARAMS: [&str; 3] = ["dbname", "user", "password"];

/// The name of the daemons' working directory, inside the directory of the test.
const WORKING_DIR: &str = "work";

/// The file the daemon loads variables from.
const DOTENV_FILE: &str = ".env";

/// A database, a store directory and a working directory that belong to a single test.
///
/// `#[sqlx::test(migrations = false)]` creates the database and drops it when the test
/// passes (a failed test keeps it for inspection). The directories are deleted when this
/// value is dropped. A daemon restarted on the same `TestEnv` finds the same data.
pub struct TestEnv {
    database: PgConnectOptions,
    store: Store,
    /// The directory of the test, which holds the daemons' working directory.
    root: PathBuf,
    /// See [`TestEnv::daemon_vars`].
    daemon_vars: Vec<(&'static str, String)>,
}

impl TestEnv {
    /// Wraps the database created by `#[sqlx::test]` and creates a fresh store directory and
    /// a fresh working directory.
    ///
    /// # Panics
    ///
    /// Panics if `DATABASE_URL` is not set or is not a URL, if the database has no name, or
    /// if a directory can't be created.
    pub fn new(database: PgConnectOptions) -> Self {
        let server_url = std::env::var(SERVER_URL_VAR)
            .expect("DATABASE_URL must be set: `#[sqlx::test]` creates the test database from it");
        Self::on_server(&server_url, |name| std::env::var(name).ok(), database)
    }

    /// Like [`TestEnv::new`], for a database on the server that the test process reaches
    /// with `server_url` and with the libpq variables that `libpq_var` returns. Only the
    /// harness calls it, with the settings of the test process or, in its own tests, with
    /// fixed ones.
    pub(crate) fn on_server(
        server_url: &str,
        libpq_var: impl Fn(&str) -> Option<String>,
        database: PgConnectOptions,
    ) -> Self {
        let store = Store::new_random_on_tmp().expect("failed to create the store directory");
        let daemon_vars = daemon_vars(server_url, libpq_var, &database, &store.root);
        let root = create_root();
        Self {
            database,
            store,
            root,
            daemon_vars,
        }
    }

    /// A name unique to this test, used for the files that belong to it.
    ///
    /// # Panics
    ///
    /// Panics if the database has no name.
    pub fn name(&self) -> &str {
        database_name(self.database.get_database())
    }

    /// Opens a pool of one connection to the test's database, from the options `pool` that
    /// `#[sqlx::test]` gives to the test.
    ///
    /// # Panics
    ///
    /// Panics if the connection fails.
    pub async fn connect(&self, pool: PgPoolOptions) -> PgPool {
        pool.max_connections(1)
            .connect_with(self.database.clone())
            .await
            .expect("failed to connect to the test database")
    }

    /// The directory the daemons of this test run in.
    ///
    /// The daemon loads the first `.env` file it finds in its working directory or above it.
    /// This directory holds an empty one, so no file above it is ever loaded.
    pub fn working_dir(&self) -> PathBuf {
        self.root.join(WORKING_DIR)
    }

    /// The environment variables that point the daemon to this database and store. Every
    /// call returns the same variables, so a restarted daemon uses the same database and
    /// store.
    pub fn daemon_vars(&self) -> &[(&'static str, String)] {
        &self.daemon_vars
    }

    /// Whether the variable `name` selects the database or the store of the daemon: a test
    /// must not set it, or its daemon could use, and migrate, a database that is not its own.
    pub fn owns(name: &str) -> bool {
        DAEMON_VARS.contains(&name) || CONNECTION_VARS.contains(&name)
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        // Nothing can be done about a directory that can't be removed.
        fs::remove_dir_all(&self.root).ok();
    }
}

/// Creates the directory of a test, readable only by its owner, and in it the daemons'
/// working directory with an empty `.env` file. Returns the directory of the test.
fn create_root() -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "mosaicod-black-box-{pid}-{random}",
        pid = std::process::id(),
        random = mosaicod_core::random::alphabetic(10)
    ));
    let working_dir = root.join(WORKING_DIR);
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .and_then(|()| fs::create_dir(&working_dir))
        .and_then(|()| fs::write(working_dir.join(DOTENV_FILE), ""))
        .expect("failed to create the working directory of the daemon");

    root
}

/// The name of the database of a test, which `#[sqlx::test]` sets in its connection options.
///
/// # Panics
///
/// Panics without a name: the daemon would use, and migrate, the default database of the
/// server.
fn database_name(name: Option<&str>) -> &str {
    name.expect("the database of a test has a name")
}

/// Whether `value` is the PEM text of a certificate or of a key, as sqlx tells it from the
/// path of a file.
fn is_pem(value: &str) -> bool {
    let value = value.trim();
    value.starts_with("-----BEGIN") && value.ends_with("-----")
}

/// The absolute form of `path`, the path of a file the daemon reads. The daemon runs in
/// another directory than the test, where a relative path would name another file. An empty
/// value names no file and is returned as it is.
///
/// # Panics
///
/// Panics if the current directory, which a relative path starts from, can't be read.
pub fn absolute(path: impl AsRef<Path>) -> PathBuf {
    let path = path.as_ref();
    if path.as_os_str().is_empty() {
        return path.to_owned();
    }
    std::path::absolute(path).expect("failed to make the path of a file absolute")
}

/// Like [`absolute`], for the path of a certificate or key file held in a string.
fn absolute_str(path: &str) -> String {
    absolute(path).to_string_lossy().into_owned()
}

/// Maps a database and a store directory to the daemon's configuration variables.
///
/// `server_url` and `libpq_var` are the URL and the libpq variables the test process
/// reaches the database server with. The daemon gets the same URL and the same variables
/// (see [`CONNECTION_VARS`]), so it reaches the server in the same way, with these changes:
/// the URL names `database` and holds no credentials (the user has its own variable, and
/// the daemon reads the password from its environment), and the relative paths of
/// certificate and key files are made absolute. An empty certificate setting stays empty. A
/// key given as PEM text stays in its variable and never reaches the URL, which the daemon
/// prints.
///
/// The filesystem store lives at `<endpoint path>/<bucket>`, so the directory is split into
/// its parent (the endpoint) and its name (the bucket).
///
/// # Panics
///
/// Panics if `server_url` is not a URL, if `database` has no name, or if the store directory
/// has no parent or no name.
fn daemon_vars(
    server_url: &str,
    libpq_var: impl Fn(&str) -> Option<String>,
    database: &PgConnectOptions,
    store: &Path,
) -> Vec<(&'static str, String)> {
    let mut url = Url::parse(server_url).expect("DATABASE_URL should be a URL");
    url.set_path(database_name(database.get_database()));
    if !url.username().is_empty() || url.password().is_some() {
        url.set_password(None)
            .and_then(|()| url.set_username(""))
            .expect("a URL with credentials has a host, so they can be removed");
    }
    let query: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(key, _)| !REPLACED_PARAMS.contains(&key.as_ref()))
        .map(|(key, value)| {
            let value = if CERTIFICATE_PARAMS.contains(&key.as_ref()) {
                absolute_str(&value)
            } else {
                value.into_owned()
            };
            (key.into_owned(), value)
        })
        .collect();
    if query.is_empty() {
        url.set_query(None);
    } else {
        url.query_pairs_mut().clear().extend_pairs(query);
    }
    let connection_vars = CONNECTION_VARS.into_iter().filter_map(|name| {
        let value = libpq_var(name)?;
        let is_path = CERTIFICATE_VARS.contains(&name) && !is_pem(&value);
        Some((name, if is_path { absolute_str(&value) } else { value }))
    });
    let endpoint = store.parent().expect("the store directory has a parent");
    let bucket = store.file_name().expect("the store directory has a name");

    [
        ("MOSAICOD_DB_URL", url.into()),
        ("MOSAICOD_DB_USER", database.get_username().to_owned()),
        (
            "MOSAICOD_STORE_ENDPOINT",
            format!("file://{endpoint}", endpoint = endpoint.display()),
        ),
        (
            "MOSAICOD_STORE_BUCKET",
            bucket.to_string_lossy().into_owned(),
        ),
    ]
    .into_iter()
    .chain(connection_vars)
    .collect()
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use sqlx::postgres::PgSslMode;

    use super::*;

    const SERVER_URL: &str = "postgresql://tester:secret@db.example:5433/mosaico";
    const STORE: &str = "/tmp/abcdef";

    /// The options of the database of a test, as `#[sqlx::test]` builds them.
    fn test_database(server_url: &str) -> PgConnectOptions {
        let server: PgConnectOptions = server_url.parse().unwrap();
        server.database("_sqlx_test_42")
    }

    /// The daemon's variables for the database of a test on the server at `server_url`,
    /// reached with the libpq variables `libpq`.
    fn vars_on(server_url: &str, libpq: &[(&str, &str)]) -> Vec<(&'static str, String)> {
        let libpq_var = |name: &str| {
            let (_, value) = libpq.iter().find(|(key, _)| *key == name)?;
            Some((*value).to_owned())
        };
        daemon_vars(
            server_url,
            libpq_var,
            &test_database(server_url),
            Path::new(STORE),
        )
    }

    fn var<'a>(vars: &'a [(&'static str, String)], name: &str) -> &'a str {
        let Some((_, value)) = vars.iter().find(|(key, _)| *key == name) else {
            panic!("{name} is not set");
        };
        value
    }

    /// The options the daemon builds from the database URL it is given.
    fn daemon_options(vars: &[(&'static str, String)]) -> PgConnectOptions {
        var(vars, "MOSAICOD_DB_URL").parse().unwrap()
    }

    #[test]
    fn daemon_vars_point_to_the_test_database_without_credentials() {
        let server_urls = [
            SERVER_URL,
            "postgresql://db.example:5433/mosaico?user=tester&password=secret&dbname=mosaico",
        ];

        for server_url in server_urls {
            let vars = vars_on(server_url, &[]);

            assert_eq!(
                var(&vars, "MOSAICOD_DB_URL"),
                "postgresql://db.example:5433/_sqlx_test_42"
            );
            assert_eq!(var(&vars, "MOSAICOD_DB_USER"), "tester");
            assert!(
                vars.iter().all(
                    |(key, value)| *key != "MOSAICOD_DB_PASSWORD" && !value.contains("secret")
                ),
                "the password must not be passed, the daemon reads it from its environment: \
                 {vars:?}"
            );
        }
    }

    #[test]
    fn daemon_vars_keep_the_socket_directory_of_the_database() {
        let vars = vars_on("postgresql://localhost/mosaico?host=/custom/pg", &[]);

        let options = daemon_options(&vars);
        assert_eq!(options.get_socket(), Some(&PathBuf::from("/custom/pg")));
        assert_eq!(options.get_database(), Some("_sqlx_test_42"));
    }

    /// A URL without a host, completed by the libpq variables, is a valid way to reach a
    /// local server: the daemon gets the same URL and the same variables.
    #[test]
    fn daemon_vars_pass_the_libpq_variables_of_a_url_without_a_host() {
        let libpq = [
            ("PGHOST", "/var/run/postgresql"),
            ("PGPORT", "5433"),
            ("PGUSER", "tester"),
            ("PGPASSWORD", "secret"),
            ("PGDATABASE", "mosaico"),
        ];

        let vars = vars_on("postgresql:///mosaico", &libpq);

        assert_eq!(var(&vars, "MOSAICOD_DB_URL"), "postgresql:///_sqlx_test_42");
        assert_eq!(var(&vars, "PGHOST"), "/var/run/postgresql");
        assert_eq!(var(&vars, "PGPORT"), "5433");
        assert!(
            vars.iter()
                .all(|(key, _)| !["PGUSER", "PGPASSWORD", "PGDATABASE"].contains(key)),
            "only the variables that say how to reach the server are passed: {vars:?}"
        );
    }

    #[test]
    fn daemon_vars_keep_the_tls_settings_of_the_database() {
        let vars = vars_on(
            "postgresql://db.example/mosaico?sslmode=verify-full&sslrootcert=/certs/ca.pem",
            &[("PGSSLCERT", "/certs/client.pem")],
        );

        assert!(matches!(
            daemon_options(&vars).get_ssl_mode(),
            PgSslMode::VerifyFull
        ));
        let url = var(&vars, "MOSAICOD_DB_URL");
        assert!(
            url.contains("sslrootcert=%2Fcerts%2Fca.pem"),
            "the root certificate should be kept: {url}"
        );
        assert_eq!(var(&vars, "PGSSLCERT"), "/certs/client.pem");
    }

    /// The daemon runs in another directory than the test.
    #[test]
    fn daemon_vars_make_relative_certificate_paths_absolute() {
        let vars = vars_on(
            "postgresql://db.example/mosaico?sslrootcert=certs/ca.pem&ssl-key=certs/key.pem",
            &[("PGSSLCERT", "certs/client.pem")],
        );

        let url: Url = var(&vars, "MOSAICOD_DB_URL").parse().unwrap();
        let mut paths: Vec<String> = url
            .query_pairs()
            .map(|(_, value)| value.into_owned())
            .collect();
        paths.push(var(&vars, "PGSSLCERT").to_owned());
        let expected = ["certs/ca.pem", "certs/key.pem", "certs/client.pem"]
            .map(|path| std::env::current_dir().unwrap().join(path));
        assert_eq!(paths.len(), expected.len());
        for (path, expected) in paths.iter().zip(expected) {
            assert_eq!(Path::new(path), expected);
        }
    }

    /// sqlx reads a certificate file only when it needs it: an empty setting is valid where
    /// the connection doesn't use TLS, and reaches the daemon as it is.
    #[test]
    fn daemon_vars_keep_empty_certificate_settings() {
        let vars = vars_on(
            "postgresql://db.example/mosaico?sslmode=disable&sslrootcert=",
            &[("PGSSLCERT", ""), ("PGSSLKEY", "")],
        );

        assert_eq!(
            var(&vars, "MOSAICOD_DB_URL"),
            "postgresql://db.example/_sqlx_test_42?sslmode=disable&sslrootcert="
        );
        assert_eq!(var(&vars, "PGSSLCERT"), "");
        assert_eq!(var(&vars, "PGSSLKEY"), "");
    }

    /// The daemon prints its database URL: a key given as PEM text must stay out of it.
    #[test]
    fn daemon_vars_keep_an_inline_key_out_of_the_database_url() {
        let key = "-----BEGIN PRIVATE KEY-----\nc3ludGhldGlj\n-----END PRIVATE KEY-----\n";

        let vars = vars_on(SERVER_URL, &[("PGSSLKEY", key)]);

        assert_eq!(var(&vars, "PGSSLKEY"), key);
        assert!(
            vars.iter()
                .all(|(name, value)| *name == "PGSSLKEY" || !value.contains("c3ludGhldGlj")),
            "the key must only be in its own variable"
        );
    }

    #[test]
    fn daemon_vars_keep_the_options_and_the_application_name() {
        let vars = vars_on(
            "postgresql://db.example/mosaico?options=-csearch_path%3Dpg_catalog\
             &application_name=black-box",
            &[("PGOPTIONS", "-cwork_mem=8MB"), ("PGAPPNAME", "tests")],
        );

        let options = daemon_options(&vars);
        assert_eq!(options.get_application_name(), Some("black-box"));
        assert!(
            options
                .get_options()
                .is_some_and(|options| options.ends_with("-csearch_path=pg_catalog")),
            "the options of the URL should be kept: {options:?}"
        );
        assert_eq!(var(&vars, "PGOPTIONS"), "-cwork_mem=8MB");
        assert_eq!(var(&vars, "PGAPPNAME"), "tests");
    }

    #[test]
    #[should_panic(expected = "the database of a test has a name")]
    fn database_name_refuses_a_database_without_a_name() {
        database_name(None);
    }

    /// A URL without `//` names only the database, and the libpq variables say where the
    /// server is: the database of the test replaces the one the URL names.
    #[test]
    fn daemon_vars_point_to_the_test_database_in_a_url_without_an_authority() {
        let server_urls = [
            ("postgresql:mosaico", "postgresql:_sqlx_test_42"),
            (
                "postgresql:mosaico?sslmode=disable",
                "postgresql:_sqlx_test_42?sslmode=disable",
            ),
        ];

        for (server_url, expected) in server_urls {
            let vars = vars_on(server_url, &[("PGHOST", "db.example")]);

            assert_eq!(var(&vars, "MOSAICOD_DB_URL"), expected);
            assert_eq!(
                daemon_options(&vars).get_database(),
                Some("_sqlx_test_42"),
                "the daemon should read the test database from {expected}"
            );
            assert_eq!(var(&vars, "PGHOST"), "db.example");
        }
    }

    #[test]
    fn daemon_vars_split_the_store_directory_into_endpoint_and_bucket() {
        let vars = vars_on(SERVER_URL, &[]);

        assert_eq!(var(&vars, "MOSAICOD_STORE_ENDPOINT"), "file:///tmp");
        assert_eq!(var(&vars, "MOSAICOD_STORE_BUCKET"), "abcdef");
    }

    /// A restarted daemon must find the database and the store of the first one.
    #[test]
    fn test_env_gives_every_daemon_the_same_database_and_store() {
        let env = TestEnv::on_server(SERVER_URL, |_| None, test_database(SERVER_URL));

        let vars = env.daemon_vars();

        assert_eq!(vars, env.daemon_vars());
        assert_eq!(
            var(vars, "MOSAICOD_DB_URL"),
            "postgresql://db.example:5433/_sqlx_test_42"
        );
        assert_eq!(
            format!(
                "{endpoint}/{bucket}",
                endpoint = var(vars, "MOSAICOD_STORE_ENDPOINT"),
                bucket = var(vars, "MOSAICOD_STORE_BUCKET")
            ),
            format!("file://{store}", store = env.store.root.display())
        );
    }

    #[test]
    fn test_env_owns_the_variables_of_the_database_and_of_the_store() {
        let vars = vars_on(SERVER_URL, &[]);

        for (name, _) in &vars {
            assert!(TestEnv::owns(name), "{name} should belong to the test");
        }
        assert!(TestEnv::owns("PGHOST"));
        assert!(!TestEnv::owns("MOSAICOD_PORT"));
    }

    #[test]
    fn working_dir_holds_an_empty_env_file_and_is_deleted_with_the_test_env() {
        let env = TestEnv::on_server(SERVER_URL, |_| None, test_database(SERVER_URL));
        let working_dir = env.working_dir();

        assert_eq!(
            fs::read_to_string(working_dir.join(DOTENV_FILE)).unwrap(),
            ""
        );
        let mode = fs::metadata(&env.root).unwrap().permissions().mode();
        assert_eq!(
            mode & 0o777,
            0o700,
            "only the owner should read the directory of the test"
        );

        drop(env);
        assert!(!working_dir.exists());
    }
}
