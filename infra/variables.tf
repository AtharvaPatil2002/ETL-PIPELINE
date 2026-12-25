variable "enable_streaming" {
  description = "Toggle Phase 6 streaming resources (Kinesis, Firehose, DynamoDB, Lambda consumer)"
  type        = bool
  default     = true
}

variable "tags" {
  description = "Common tags applied to Phase 6 streaming resources"
  type        = map(string)
  default = {
    Project = "pharma-data-44"
    Phase   = "6-streaming"
  }
}