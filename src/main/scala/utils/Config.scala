package utils

object Config {

  // The local directory containing this repository
  val projectDir :String = "/Users/elvisperlika/Magistrale/BD - Big Data/lab-cse-25-26"
  // The name of the shared bucket on AWS S3 to read datasets (so you don't need to upload them in your bucket)
  val s3sharedBucketName :String = "unibo-bd2526-egallinucci-shared"
  // The name of your bucket on AWS S3
  val s3bucketName :String = "unibo-bd2526-lelvise-test"
  // The path to the credentials file for AWS (if you follow instructions, this should not be updated)
  val credentialsPath :String = "/aws_credentials.txt"

}
