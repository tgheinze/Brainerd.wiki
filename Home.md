Welcome to the Brainerd wiki!
## Purpose
I started to develop a framework to replace UIMA that would scale better for high volume input (like social media). "Brainerd" was the first step towards that. 

## Implementation
Brainerd provides two types of pipelines, a basic pipeline and a pooled pipeline, based on UIMA's design to support hierarchal annotations and a CAS (common access structure).  The pooled pipeline uses reactive programming. Since this was written using Scala 2.9.2 and the original Scala actor model, that part of the code is out of date (to run under Scala 2.11.x it would need to use Akka actors). However, I think the concept is worth documenting.
 
**Basic Pipeline**
The basic pipeline is just a sequence of components that extend a Component trait. This trait provides a "process" function that takes a CAS object as a parameter:
 
    trait Component extends Logging { 
      def process(c: CAS): Unit
      override def finalize() = {}
    }
 
There is also a trait that defines a factory for creating Components:
 
    trait ComponentFactory {
      def apply(): Component
      def apply(p: Map[Symbol, Any]): Component
    }
 
So like UIMA, you create a set of components, create a CAS, then call the components sequentially. In the original UIMA, you need to create several configuration files for a type system and for the pipeline, and then run the pipeline using a controller class of some sort (either the native CPE or the NLPFramework controller I developed). Brainerd is closer to the way UIMAFit operates. The pipeline components are instantiated by an application (not a controller and configuration file). The components are added to a BasicPipeline object and the pipeline is given a CAS to run with. The factory trait supports an alternative way to create a Component with a Map that can be used for dependency injection of Component values (like UIMAFit annotations or UIMA configurations). Since the Map values are of type Any, they can be functions (or even collections of functions) that can be used to modify a Component's base behavior.
 
When this was written, I looked at the different options available for dependency injection in Scala. The Scala version of Spring for dependency injection was just a port of the Java implementation, so it did not support a way to inject a function as a dependency (which is something I wanted for pipeline Components). Another option was the Scala Cake pattern. That was in its early stages of definition and a little too esoteric for my Scala skills at the time. At this point in time, I'd recommend looking at some of the work being done by Typesafe (which we used in Monitor, SANE, and other Scala based development).
 
A basic pipeline  example can be found at: src/main/scala/org/heinze/brainerd/framework/pipeline/BasicPipelineExample.scala
 
The pipeline is created in the main function:
 
    val pipeline = new PooledPipeline
    pipeline ++ (MongoReader, 4, parameters)
    pipeline ++ (RADTokenizerSentenceSplitter, 4)
    pipeline ++ (Annotator, 2, parmSet1)
    pipeline ++ (Annotator, 2, parmSet2)
    pipeline ++ (MongoWriter, 2, parameters)
 
In this example there are a few existing components: one that reads records from a Mongo database, one that tokenizes the text in the record, two versions of an Annotator component each initialized with different parameters (again, in UIMAFit this would have been via java annotations -  but this is more flexible since I could initialize by sending functions), and finally a writer component.
 
In this example I first get a collection of database ids that I want to process, then loop through that collection, inserting the id in a new CAS and running the pipeline:
 
    var cas: CAS = _
    oids.foreach(oid => {
      println(oid)
      import com.mongodb.casbah.commons.MongoDBObject
      cas = new CAS()
      val mo = MongoDBObject("OID" -> oid)
      cas.metadata = mo.toString
      pipeline run cas
    })
 
**Pooled Pipeline**
In a pooled pipeline, the pipeline consists of a sequence of Component pools.  Unfortunately my naming got a little confused here: the pools are implemented by the class ComponentFactoryLoaderPool, which contain collections of ComponentLoader objects. I wanted to re-use the same Component and ComponentFactory classes. So when a ComponentFactoryLoaderPool is created, it uses the ComponentFactory (which is why the term "factory" was used in the name) to create multiple ComponentLoaders which are Scala Actors and these wrap the actual Component.
 
Recommendation: since Scala 2.11.x uses Akka actors and supports the creation of actor pools, I'd just re-write the whole thing. Actually, I have an example of this process in the Akka archive documentation (see Akka Experiments).
 
If you look at the pooled pipeline example, src/main/scala/org/heinze/brainerd/framework/pipeline/PooledPipelineExample.scala, you'll see that creating a pooled pipeline is similar to creating a basic pipeline:
 
    val pipeline = new PooledPipeline
    pipeline ++ (MongoReader, 4, parameters)
    pipeline ++ (RADTokenizerSentenceSplitter, 4)
    pipeline ++ (Annotator, 2, parmSet1)
    pipeline ++ (Annotator, 2, parmSet2)
    pipeline ++ (MongoWriter, 2, parameters)

The only real difference here is that I used tuples so I could pass in the number of components in the pool. For example, the above example will use four parallel actors to access the database. The example is pretty much identical to the basic example except for two additional functions that handle monitoring the pipeline pools to detect when the last CAS has finished processing. Again, the Akka framework will handle this as well as obviating the need to pre-set the size of the component pools and supports distributing the components and pools over multiple machines. But the idea is the same.
 
In a pooled pipeline, a CAS is passed as a message into the first pool in the pipeline. The pool passes the message to the first available component in the pool. When the component is finished, it send the CAS back as a message to the pool, which then sends it as a message to the next pool in the pipeline.
 
 
**Annotations and the Flexible Type System**
The other purpose of Brainerd was to create an alternative to using UIMA types to encode named entities as annotions in a CAS. Like in UIMA, a Brainerd CAS (see src/main/scala/org/heinze/brainerd/framework/artifacts/View.scala) supports multiple Views. A View is associated with a Scala symbol (keep in mind, this was my second Scala application and I had a goal of turning this into a DSL for entity extraction, so I'd probably do it differently now). In UMIA, you have to pre-define what annotation types the CAS will support. In Brainerd, you can create types "on the fly" by just adding type relations within a component. For example, if a component's task is to add annotations that define sentence and word boundaries, it first adds those types to the View in the process function:
 
    c('text).addRelation('root -> 'Doc)
    c('text).addRelation('Doc -> 'Sent)
    c('text).addRelation('Sent -> 'Token)
 
Here the "text" view now has a structure that says that a Document contains Sentences, and that Sentences contain Tokens. These types can then be referenced by all subsequent components in the pipeline (if they used the same symbol).
 
To add an annotation for a Token type that starts at offset 98 to end offset at 110 in the text View:
 
    c('text)('Token, 98, 110)
 
Also, every annotation has a metadata String so that you add information. For example, if you wanted to add a "threat score" or "relevancy score" to a sentence:
 
    val s = (100, 136)  //some sentence boundaries
    val a = c('text)('Sent, s._1, s._2)  //reference to the created annotation in the CAS
    a.meta = """{"score":0.935}"""  //add a JSON string with some meaningful information

For analysis purposes, the View class provides several helper functions:
def get(annot: Symbol): List[Annotation]                                returns a list of all annotations of a given type
def getSorted(annot: Symbol): TreeMap[Int, Annotation]       returns a sorted map of annotations of a given type - used for getting sub-iterators by using a for/yield monad
def getAll(annot: Symbol): List[Annotation]                            returns a list of all annotations and of a given type and all of its children types
def getAllSorted(annot: Symbol): TreeMap[Int, Annotation]   returns a sorted map of all annotations and of a given type and all of its children types
def getRelationships(annot: Symbol): List[Symbol]                returns a list of all types that are children of a given type
def setText(text: String)                                                          set the contents of the view
def getText()                                                                           get the contents of the view
def addRelation(pair: (Symbol, Symbol))                               add a type relationship to the view