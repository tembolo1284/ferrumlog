//! Command-line arguments.

use clap::{Args, Parser, Subcommand};
use fl_client::TlsFlags;
use fl_types::{ProducerEpoch, ProducerId, ProducerStamp, Sequence};

/// The parsed command line.
#[derive(Parser, Debug)]
#[command(
    name = "fl",
    version,
    about = "Command-line client for ferrumlog",
    long_about = None
)]
pub struct Cli {
    /// Nodes to contact, separated by commas. List every node you know.
    #[arg(
        short,
        long,
        global = true,
        env = "FERRUMLOG_ENDPOINTS",
        value_delimiter = ',',
        default_value = "127.0.0.1:7001"
    )]
    pub endpoints: Vec<String>,

    /// Seconds to wait for a reply before giving up on a node.
    #[arg(long, global = true, default_value_t = 10)]
    pub timeout: u64,

    /// The TLS files, for a cluster that was started with TLS.
    #[command(flatten)]
    pub tls: TlsFlags,

    /// What to do.
    #[command(subcommand)]
    pub command: Command,
}

/// One `fl` subcommand.
#[derive(Subcommand, Clone, PartialEq, Eq, Debug)]
pub enum Command {
    /// List the topics and how many records each holds.
    Topics,

    /// Create a topic. Does nothing if it already exists.
    CreateTopic {
        /// Name of the topic.
        name: String,
    },

    /// Append records to a topic.
    Produce {
        /// Topic to write to.
        topic: String,

        /// Records to write, one per argument. With none, reads one record
        /// per line from standard input and skips blank lines.
        values: Vec<String>,

        /// Key to attach to every record.
        #[arg(short, long)]
        key: Option<String>,

        /// Most records sent in one request.
        #[arg(long, default_value_t = 100)]
        batch: usize,

        /// Who the records are from, when they are written as a
        /// registered producer.
        #[command(flatten)]
        stamp: Stamp,
    },

    /// Register a producer and print its id, its epoch, and the next
    /// sequence for each topic it has written to. Registering a name
    /// again shuts out whoever was using it before.
    InitProducer {
        /// Name of the producer.
        name: String,
    },

    /// Read records from a topic, printing offset, key, and value.
    Consume {
        /// Topic to read from.
        topic: String,

        /// Where to start: earliest, latest, or an offset.
        #[arg(long, default_value = "earliest", value_parser = parse_start)]
        from: Start,

        /// Keep running and print new records as they arrive.
        #[arg(short, long)]
        follow: bool,

        /// Stop after this many records.
        #[arg(short = 'n', long)]
        max: Option<u64>,
    },

    /// Show the status of every node.
    Status,
}

/// What `fl produce` needs to write as a registered producer. Either all
/// three are given or none.
#[derive(Args, Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Stamp {
    /// Write as this producer, so that sending the same records again
    /// cannot write them twice. Takes the id that `fl init-producer`
    /// printed, and needs --epoch and --sequence too.
    #[arg(long, requires_all = ["epoch", "sequence"])]
    pub producer_id: Option<u32>,

    /// The producer's epoch, as `fl init-producer` printed it.
    #[arg(long, requires = "producer_id")]
    pub epoch: Option<u32>,

    /// Sequence of the first request. Each further request takes the
    /// next one.
    #[arg(long, requires = "producer_id")]
    pub sequence: Option<u64>,
}

impl Stamp {
    /// The stamp for the first request, if the command writes as a
    /// producer.
    pub fn first(&self) -> Option<ProducerStamp> {
        Some(ProducerStamp {
            producer: ProducerId::new(self.producer_id?),
            epoch: ProducerEpoch::new(self.epoch?),
            sequence: Sequence::new(self.sequence?),
        })
    }
}

/// Where `fl consume` starts reading.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Start {
    /// The first record in the topic.
    Earliest,
    /// Past the last record, so only new ones are shown.
    Latest,
    /// A specific offset.
    Offset(u64),
}

fn parse_start(value: &str) -> Result<Start, String> {
    match value {
        "earliest" => Ok(Start::Earliest),
        "latest" => Ok(Start::Latest),
        other => other
            .parse()
            .map(Start::Offset)
            .map_err(|_| format!("expected earliest, latest, or an offset, got {other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("fl").chain(args.iter().copied())).unwrap()
    }

    #[test]
    fn defaults() {
        let cli = parse(&["topics"]);
        assert_eq!(cli.endpoints, ["127.0.0.1:7001"]);
        assert_eq!(cli.timeout, 10);
        assert_eq!(cli.command, Command::Topics);
    }

    #[test]
    fn endpoints_split_on_commas_before_or_after_the_command() {
        let before = parse(&["--endpoints", "n1:7001,n2:7001", "status"]);
        assert_eq!(before.endpoints, ["n1:7001", "n2:7001"]);
        let after = parse(&["status", "-e", "n1:7001,n2:7001,n3:7001"]);
        assert_eq!(after.endpoints.len(), 3);
        assert_eq!(after.command, Command::Status);
    }

    #[test]
    fn produce_arguments() {
        let cli = parse(&[
            "produce", "quotes", "a", "b c", "-k", "UST10Y", "--batch", "5",
        ]);
        assert_eq!(
            cli.command,
            Command::Produce {
                topic: "quotes".into(),
                values: vec!["a".into(), "b c".into()],
                key: Some("UST10Y".into()),
                batch: 5,
                stamp: Stamp::default(),
            }
        );

        let from_stdin = parse(&["produce", "quotes"]);
        assert_eq!(
            from_stdin.command,
            Command::Produce {
                topic: "quotes".into(),
                values: vec![],
                key: None,
                batch: 100,
                stamp: Stamp::default(),
            }
        );
    }

    #[test]
    fn producer_arguments() {
        let cli = parse(&["init-producer", "planck"]);
        assert_eq!(
            cli.command,
            Command::InitProducer {
                name: "planck".into()
            }
        );

        let cli = parse(&[
            "produce",
            "audit",
            "a",
            "--producer-id",
            "7",
            "--epoch",
            "2",
            "--sequence",
            "40",
        ]);
        let Command::Produce { stamp, .. } = cli.command else {
            panic!("expected produce");
        };
        assert_eq!(
            stamp.first(),
            Some(ProducerStamp {
                producer: ProducerId::new(7),
                epoch: ProducerEpoch::new(2),
                sequence: Sequence::new(40),
            })
        );
        assert_eq!(Stamp::default().first(), None);
    }

    #[test]
    fn the_tls_flags_go_anywhere_on_the_line() {
        let files = [
            "--tls-cert",
            "me.pem",
            "--tls-key",
            "me.key",
            "--tls-ca",
            "ca.pem",
        ];
        let before: Vec<&str> = files.iter().copied().chain(["status"]).collect();
        let after: Vec<&str> = ["status"].into_iter().chain(files).collect();
        for args in [before, after] {
            let cli = parse(&args);
            assert_eq!(cli.tls.cert.as_deref(), Some("me.pem".as_ref()));
            assert_eq!(cli.tls.key.as_deref(), Some("me.key".as_ref()));
            assert_eq!(cli.tls.ca.as_deref(), Some("ca.pem".as_ref()));
            // The files do not exist, and the error says which one.
            let error = cli.tls.load().unwrap_err().to_string();
            assert!(error.contains("me.pem"), "{error}");
        }

        // Without them, TLS is off.
        assert!(parse(&["status"]).tls.load().unwrap().is_none());

        // Some of the three is a mistake, and it is caught before
        // anything is sent.
        let cli = parse(&["status", "--tls-ca", "ca.pem"]);
        let error = cli.tls.load().unwrap_err().to_string();
        assert!(error.contains("go together"), "{error}");
    }

    #[test]
    fn consume_arguments() {
        let cli = parse(&["consume", "quotes"]);
        assert_eq!(
            cli.command,
            Command::Consume {
                topic: "quotes".into(),
                from: Start::Earliest,
                follow: false,
                max: None,
            }
        );

        let cli = parse(&["consume", "quotes", "--from", "42", "-f", "-n", "10"]);
        assert_eq!(
            cli.command,
            Command::Consume {
                topic: "quotes".into(),
                from: Start::Offset(42),
                follow: true,
                max: Some(10),
            }
        );

        let cli = parse(&["consume", "quotes", "--from", "latest"]);
        assert!(matches!(
            cli.command,
            Command::Consume {
                from: Start::Latest,
                ..
            }
        ));
    }

    #[test]
    fn bad_input_is_rejected() {
        for args in [
            vec!["fl"],
            vec!["fl", "consume"],
            vec!["fl", "consume", "quotes", "--from", "yesterday"],
            vec!["fl", "consume", "quotes", "--from", "-3"],
            vec!["fl", "create-topic"],
            vec!["fl", "init-producer"],
            // A stamp is all three or nothing.
            vec!["fl", "produce", "audit", "a", "--producer-id", "7"],
            vec!["fl", "produce", "audit", "a", "--epoch", "2"],
            vec!["fl", "produce", "audit", "a", "--sequence", "0"],
            vec![
                "fl",
                "produce",
                "audit",
                "a",
                "--producer-id",
                "7",
                "--sequence",
                "0",
            ],
            vec!["fl", "frobnicate"],
        ] {
            assert!(Cli::try_parse_from(&args).is_err(), "{args:?}");
        }
    }
}
