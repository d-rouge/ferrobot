//! One guarded maintenance cycle. Entries always stay disabled.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    roboperp_bot::lighter_testnet::cli::maintain_once()
}
