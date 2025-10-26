name := "akka-streams-homework"

version := "1.0"

scalaVersion := "2.13.12"

val akkaVersion = "2.6.21"

libraryDependencies ++= Seq(
  "com.typesafe.akka" %% "akka-stream" % akkaVersion,
  "com.typesafe.akka" %% "akka-actor-typed" % akkaVersion,
  "ch.qos.logback" % "logback-classic" % "1.2.11"
)