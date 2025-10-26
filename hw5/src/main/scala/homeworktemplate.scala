
import akka.actor.ActorSystem
import akka.stream.scaladsl.{Broadcast, Flow, GraphDSL, Keep, RunnableGraph, Sink, Source, ZipWith}
import akka.stream.{FlowShape, Materializer}
import scala.concurrent.Future

object homeworktemplate {

  def main(args: Array[String]): Unit = {
    // Инициализация ActorSystem и Materializer (среда для выполнения потоков)
    implicit val system: ActorSystem = ActorSystem("GraphFusion")
    implicit val materializer: Materializer = Materializer(system)

    // Определение графа как переиспользуемого компонента (FlowShape)
    val processingGraph = GraphDSL.create() { implicit builder =>
      import GraphDSL.Implicits._

      // --- Компоненты графа ---
      val broadcast = builder.add(Broadcast[Int](3)) // Разделяет поток на 3
      val zip = builder.add(ZipWith[Int, Int, Int, Int](_ + _ + _)) // Объединяет 3 потока, суммируя их элементы

      // --- Сборка графа: broadcast -> 3 потока трансформации -> zip ---
      broadcast.out(0) ~> Flow[Int].map(_ * 10) ~> zip.in0
      broadcast.out(1) ~> Flow[Int].map(_ * 2)  ~> zip.in1
      broadcast.out(2) ~> Flow[Int].map(_ * 3)  ~> zip.in2

      // Определяем "вход" (broadcast.in) и "выход" (zip.out) нашего компонента
      FlowShape(broadcast.in, zip.out)
    }

    println("Запуск Akka Streams графа...")

    // Создание источника, подключение графа обработки и запуск с выводом в Sink
    val done: Future[akka.Done] =
      Source(1 to 5)
        .via(processingGraph)
        .toMat(Sink.foreach(result => println(s"Результат: $result")))(Keep.right)
        .run()

    // Асинхронное завершение ActorSystem после окончания работы потока
    implicit val ec = system.dispatcher
    done.onComplete { _ =>
      println("Обработка завершена.")
      system.terminate()
    }
  }
}
