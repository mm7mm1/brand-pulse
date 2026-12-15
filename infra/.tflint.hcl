# tflint for both roots (infra/ and infra/snowflake/):
#   tflint --init --config "$PWD/infra/.tflint.hcl"
#   tflint --chdir infra --config "$PWD/infra/.tflint.hcl"
config {
  call_module_type = "none"
}

plugin "terraform" {
  enabled = true
  preset  = "recommended"
}

# Checks values the google provider only rejects at apply time (machine types, regions...)
plugin "google" {
  enabled = true
  version = "0.41.0"
  source  = "github.com/terraform-linters/tflint-ruleset-google"
}
