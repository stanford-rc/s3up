/*
s3up uploads files to S3 storage and verifies that they arrived intact.  It
can also copy objects from S3, pack many files into a few tar volumes, and
restore or check what it packed.

README.md is an overview and REFERENCE.md the full reference.  Both are
built into the program: "s3up -h" prints the overview, and "s3up -help
<topic>" one part of the reference.
*/
package main
