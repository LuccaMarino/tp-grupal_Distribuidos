# Documento de Arquitectura – Wikipedia Article Analysis
**Sistemas Distribuidos I (75.74) – TP Grupal**

**Grupo 21**:
Integrantes: Santiago Tomas Corrado, Lucca Emiliano Marino, Pedro Tomas Ciliberto

Este documento sigue el modelo 4+1 Views. Describe el sistema desde distintos puntos de vista.

## Índice

1. [Alcance](#1-alcance)
2. [Arquitectura de alto nivel](#2-arquitectura-de-alto-nivel)
3. [Objetivos y restricciones](#3-objetivos-y-restricciones)
4. [Vista lógica](#4-vista-lógica)
5. [Vista de procesos](#5-vista-de-procesos)
6. [Vista de desarrollo](#6-vista-de-desarrollo)
7. [Vista física](#7-vista-física)
8. [Vista de tolerancia a fallas](#8-vista-de-tolerancia-a-fallas)
9. [Tamaño y rendimiento](#9-tamaño-y-rendimiento)
10. [Tareas y división entre integrantes](#10-tareas-y-división-entre-integrantes)


## 1. Alcance

El sistema analiza artículos de Wikipedia (en inglés y en francés) que un cliente le envía, y le devuelve el resultado de 5 consultas. El procesamiento se reparte entre varios procesos (controles) que trabajan en paralelo y se comunican con un MOM.



## 2. Arquitectura de alto nivel

El sistema es un pipeline: los datos entran por un único punto (Gateway), pasan por una cadena de controles conectados por colas y los resultados vuelven por el mismo punto. Cada mensaje lleva el `client_id` del cliente que lo originó de forma que varios clientes pueden usar el sistema a la vez y los controles saben en todo momento a quien corresponde cada dato y resultado, para poder devolver las consultas al cliente correcto.

![diagrama de arquitectura de alto nivel](diagramas/arquiAN.png)

## 3. Objetivos y restricciones

**Objetivos**
- Que el sistema escale al aumentar los clientes, el volumen de datos y la cantidad de réplicas.
- Que cliente y sistema trabajen en streaming: se procesa y se responde a medida que llegan los datos, sin cargar todo en memoria.
- Que el sistema tolere la caída de cualquiera de sus controles en cualquier momento, entregando los mismos resultados al cliente que en una ejecución sin caídas.
- Que cada resultado llegue al cliente una sola vez, aunque algún control lo reenvíe luego de recuperarse de una caída.

**Restricciones**
- Se comunica mediante colas y exchanges de RabbitMQ, con un middleware propio que oculte esa comunicación al resto del código.
- No se permiten **sleep** para sincronizar o **spin locks** para poolear.
- Al menos la mitad de los tipos de control deben poder replicarse.
- El sistema se despliega con `docker-compose`.
- Cierre ordenado de cada proceso cuando se le indica que debe terminar.
- Docker solo puede usarse para reiniciar contenedores, no para obtener información sobre la disponibilidad de algún nodo.
- La disponibilidad de un nodo se verifica comunicándose con él.
- Se debe usar un algoritmo de consenso implementado por el grupo.
- No se permite el uso de bibliotecas externas para el consenso, la tolerancia a fallas o la recuperación.


## 4. Vista lógica

Funcionalidad del sistema: mostramos cómo se transforman los datos hasta llegar a cada resultado. Utilizamos diagramas DAG para esto:

### 4.1 Envio de imagen y url (Q1 y Q2)

![DAG de Q1 y Q2](diagramas/DAG_Q1y2.png)

Se extrae la fecha, url y url de imagen de cada articulo para responder las querys Q1 (artículos anteriores a 2021) y Q2 (artículos anteriores a 2021 e idioma del articulo debe ser ingles).

### 4.2 Conteo de palabras por idioma (Q3 y Q4)

![DAG de Q3 y Q4](diagramas/DAG_Q3y4.png)

El abstract de cada artículo se limpia (se sacan las stopwords) y se registran sus palabras, conciderando idioma para Q3. Esos conteos parciales se suman entre todos los artículos y se obtienen las 20 palabras más usadas (Q4) y las palabras que aparecen en inglés y en francés (Q3).

### 4.3 Cálculo del promedio y filtrado por largo de abstract (Q5)

![DAG de Q5](diagramas/DAG_Q5.png)

Los artículos anteriores a 2021 se usan para calcular el promedio global del largo de abstract. Los artículos de 2021 en adelante esperan a conocer ese promedio y recién entonces se filtran.


## 5. Vista de procesos

Aquí mostramos cómo se comporta el sistema mientras corre: qué pasa y en qué orden.

### 5.1 Detección del fin de los datos de un cliente

![Diagrama de actividades](diagramas/actividades.png)

Como los datos de un cliente se reparten entre varias réplicas, hay que saber cuándo se terminaron todos. Lo mostramos con el `Q4 joiner`, que es stateful: recibe los top 20 parciales de los `Q4 aggregator` y envía al `Gateway`. Cada `Q4 aggregator`, cuando terminó de procesar los datos de un cliente, le envía su top 20 local y un EOF por la misma cola, por lo que el EOF siempre llega detrás de sus datos, y libera el estado de ese cliente (incluido su storage en disco). El `Q4 joiner` descarta los mensajes que ya procesó y los EOF de un aggregator del que ya había recibido uno, ya que pueden llegar repetidos luego de una caída. Por cada mensaje nuevo actualiza su estado y lo persiste antes de hacer el ack. Cuando llegaron todos los EOF del cliente, guarda el top 20 global y el EOF como envíos pendientes, los envía al `Gateway`, y libera el estado de ese cliente. El `Gateway`, a su vez, descarta los resultados repetidos antes de enviarlos al cliente. El resto de los controles stateful siguen un esquema similar, cambiando qué envían y en qué momento según su función (ver tabla de la sección 7.1). La principal diferencia son los aggregators de Q3 y Q4, que no persisten ni hacen el ack por cada mensaje, sino en checkpoints cada cierta cantidad de mensajes (ver sección 5.5).

### 5.2 Interacción entre el cliente y el sistema

![Secuencia general](diagramas/secuencia_gral.png)

El diagrama muestra cómo se comunica un cliente con el sistema y en qué momento recibe cada resultado. Al conectarse, el `Gateway` le asigna un `client_id`, que acompaña a todos sus mensajes dentro del sistema. El cliente envía los artículos en lotes y el `Gateway` los reenvía al sistema. Mientras el cliente sigue enviando, ya pueden volver resultados de Q1, Q2 y Q3, porque se resuelven artículo por artículo y en el caso de Q3 no se necesita el procesamiento de la totalidad de los datos para el envío de resultados. Cuando el cliente termina, envía un EOF, que el `Gateway` propaga al sistema. Después de eso se completan los resultados de Q1, Q2 y Q3, y llegan los de Q4 y Q5, que necesitan todos los datos para calcular. Cuando llegaron las 5 consultas, el `Gateway` le avisa al cliente que terminó.



## 6. Vista de desarrollo

En esta vista mostramos cómo se organiza el código.

### 6.1 Organización del código en módulos 
![Diagrama de paquetes](diagramas/paquetes.png)

- **`client` y `gateway`** son las dos aplicaciones de entrada y salida.
- **`controls`** agrupa los 8 controles restantes. Cada uno es una aplicación con su propio `Dockerfile`.
- **`middleware`** oculta RabbitMQ. Sus clases definen cómo se envía y recibe de una cola o de un exchange.
- **`message_protocol`** define el formato de los mensajes: `external` (entre cliente y gateway) e `internal` (entre controles).
- **`monitor`** es la aplicación que verifica la disponibilidad de los controles, reinicia los que se cayeron y elige al líder entre sus réplicas con el algoritmo Bully.
- **`heartbeat`** contiene el `HeartbeatResponder`, que usan todos los controles y los monitores para responder los `PING` por UDP.
- **`state_storage`** contiene el `ClientStateStorage`, que usan los controles stateful para persistir el estado de cada cliente, los ids procesados, los EOF recibidos y los envíos pendientes, y para recuperarlos al reiniciarse.


## 7. Vista física

Esta vista describe las conexiones físicas entre los componentes y qué corre dónde.

### 7.1 Controles del sistema y sus conexiones

![Diagrama de robustez](diagramas/robustez.png)

El diagrama representa los controles del sistema, las colas de RabbitMQ que los conectan y el procesamiento asociado a cada consulta. Los componentes sin estado distribuyen la carga entre sus réplicas, mientras que los componentes con estado utilizan almacenamiento para conservar los datos parciales y los EOF de cada cliente. Los nodos dentro del recuadro de "nodos monitoreados" son aquellos cuya disponibilidad verifica el monitor líder.

### Controles del sistema:

| Control | Función | Réplicas | Estado |
|---|---|---|---|
| **Gateway** | Recibe los datos del cliente y le devuelve los resultados | 1 | En memoria: las conexiones con los clientes, los EOF recibidos de cada consulta y los ids de los resultados ya enviados, para descartar duplicados |
| **Parser** | Lee cada artículo, lo clasifica y lo reparte según la consulta | varias | Ninguno |
| **Image downloader** | Descarga las imágenes de Wikimedia (Q2) | varias | Ninguno |
| **Word sum** | Cuenta las palabras de cada abstract (Q3, Q4) y envía los largos de abstract (Q5) | varias | Ninguno |
| **Q3 aggregator** | Guarda en qué idiomas apareció cada palabra de los word sum verificando el idioma del articulo y buscando coincidencias para enviar resultados Q3 al gateway | varias | En disco, por cliente: los idiomas de cada palabra en buckets, y en el estado los ids procesados, los EOF, la generación vigente de cada bucket y los envíos pendientes. En memoria: los cambios desde el último checkpoint |
| **Q4 aggregator** | Suma los conteos de palabras de todos los word sum, una vez recibidos los EOF de la combinacion WordsumxParser envia su top parcial al Q4 joiner| varias | En disco, por cliente: los conteos de palabras en buckets, y en el estado los ids procesados, los EOF, la generación vigente de cada bucket y los envíos pendientes. En memoria: los cambios desde el último checkpoint |
| **Q4 joiner** | Une los resultados parciales y arma el top de palabras final de Q4 | 1 | En disco, por cliente: los top parciales recibidos, los ids procesados, los EOF y los envíos pendientes|
| **Word counter** | Suma los largos de los abstracts viejos y envia resultados de sumas parciales al Q5 joiner | varias |En disco, por cliente: la suma parcial de largos y cantidad de artículos, los ids procesados, los EOF y los envíos pendientes |
| **Q5 joiner** | Calcula el promedio y decide qué artículos nuevos cumplen Q5 | 1 | En disco, por cliente: los artículos nuevos en un archivo, y en el estado las sumas de largos, el tamaño confirmado del archivo, los ids procesados, los EOF, el avance del envío final y los envíos pendientes|
| **Monitor** | Uno de ellos es el líder, que verifica la disponibilidad de los controles y reinicia los caídos | varias | En memoria: el líder actual y las respuestas perdidas de cada control |


### Middleware basado en grupos

El sistema utiliza un middleware basado en grupos para abstraer la comunicación entre las distintas instancias de los componentes. Cada grupo se implementa mediante un exchange de tipo `direct` en RabbitMQ identificado por nombre de grupo. Se puede crear una entidad `GroupSender`que publican mensajes en el exchange y `GroupMember` que consumen mensajes del mismo. Cada miembro posee una cola identificada por el string "{group_name}.{member_id}", siendo `member_id` el ID que identifica a esa entidad.

El middleware proporciona cuatro formas de comunicación: `send`, que distribuye mensajes entre los miembros mediante round-robin; `broadcast`, que envía un mensaje a todos los miembros; `send_partitioned`, que distribuye los datos según una clave utilizando `CRC32(key) % group_size`; y `send_by_key`, que envía un mensaje completo al miembro que corresponde a una clave con la misma función de hash. Las dos últimas garantizan que una misma clave siempre llegue al mismo miembro del grupo, incluso cuando proviene de distintos emisores.

En el sistema, `send_partitioned` se utiliza principalmente en Q3 y Q4 para distribuir las palabras entre los Aggregators. `send_by_key` se usa de wordsum a wordcounter con el id del mensaje como clave: así, si un wordsum se cae y reprocesa un mensaje, lo reenvía al mismo wordcounter, que lo descarta como duplicado (con round-robin podría ir a otro, que lo contaría de nuevo). Por otro lado, `broadcast` se utiliza para propagar mensajes de control como los EOF, que deben ser recibidos por todos los miembros correspondientes y `send` se utiliza en el resto de las comunicaciones, para distribuir la carga de procesamiento.

### 7.2 Distribución de los procesos en nodos

![Diagrama de despliegue](diagramas/despliegue.png)
(xN: cantidad de réplicas, configurable en docker-compose)

Cada control corre en su propio contenedor Docker, y solo se comunican entre sí a través de RabbitMQ, por lo que pueden repartirse en distintas máquinas sin cambiar nada. El cliente se conecta al Gateway por TCP, y el `image downloader` es el único que sale a la API de Wikimedia. Los `Monitor` corren en sus propios contenedores y se comunican por UDP, tanto con los controles (heartbeats) como entre ellos (elección y avisos del líder).


## 8. Vista de tolerancia a fallas

En esta sección explicamos como se soportan caídas de nodos en todo el sistema.

### 8.1 Caída y reinicio de un control

![Secuencia de caída y reinicio de un control](diagramas/caida_seq.png)

En este diagrama se puede observar la comunicación entre un nodo monitoreado y el monitor líder. Se puede ver comportamiento normal, caída del nodo, detección y recuperación. Esto se explica más a fondo en la sección siguiente.

### 8.2 Detección y reinicio de controles caídos

Cada control corre un hilo que responde a mensajes de heartbeat por UDP. De esta forma, para saber si un control está vivo, se le envía un `PING` y se espera recibir un `PONG` del mismo. No se usa Docker para verificar si el nodo está vivo.  

Esta verificación la hacen los `Monitor`, que tienen varias réplicas. Solo uno de ellos es líder, y este es el que se encarga de ver la disponibilidad de los controles mediante el envío y recepción del heartbeat. Cada cierto tiempo, envía un `PING` a todos los controles y espera la respuesta con un tiempo límite. Si un control no responde `MAX_MISSED_PINGS` veces seguidas, el líder lo da por caído y lo reinicia con Docker. Se exigen varias respuestas perdidas para que la pérdida de un único paquete UDP no provoque el reinicio de un control que estaba funcionando. Las otras réplicas `Monitor` se encargan de detectar una caída del líder y reelegir un nuevo líder entre ellas.

El líder se elige con el algoritmo Bully, siendo este el monitor de mayor id entre los que están vivos. El líder avisa periódicamente a los demás monitores que sigue activo, y si dejan de recibir este aviso durante un tiempo, inician una nueva elección. Así, otro monitor toma el lugar del líder caído, y como los monitores también son controles monitoreados, el nuevo líder reinicia al anterior.

### 8.3 Persistencia y recuperación del estado

Como un control puede caerse en cualquier momento, todo lo que necesita para poder continuar luego de una caída se guarda en disco y se recupera al reiniciarse.

**Persistencia y ack:** Utilizando la clase `ClientStateStorage`, los controles stateful guardan, por cada cliente, un archivo JSON con su estado, los ids de los mensajes ya procesados, los EOF recibidos y los envíos pendientes. El archivo se escribe primero en un archivo temporal y luego se reemplaza con un rename atómico, por lo que nunca queda escrito un archivo a medias. Recién después de persistir se hace el ack del mensaje a RabbitMQ. Si el control se cae antes, RabbitMQ reentrega el mensaje. Los controles stateless no guardan nada, sino que hacen el ack después de enviar todos los mensajes que generan a partir del mensaje recibido. Si se caen antes, RabbitMQ lo reentrega y lo reprocesan, generando los mismos mensajes con el mismo id.

**Deduplicación:** Como un mismo mensaje puede llegar más de una vez a un nodo, cada control descarta los mensajes cuyo id ya figura como procesado. Para lograr esto, los ids de los mensajes enviados son deterministas. Los controles stateless conservan el id del mensaje que recibieron, y los stateful guardan el mensaje con su id en la lista de envíos pendientes (en el archivo de estado del cliente) antes de enviarlo. Si un control se cae después de enviar pero antes de registrar el envío, al reiniciarse vuelve a enviar los pendientes con el mismo id, y el control siguiente lo descarta. Los EOF se deduplican por control emisor y no por id, porque todos los EOF de una etapa llevan el mismo id. Si fuera por id, se descartarían los EOF siguientes luego del primero que se recibió. Además contando emisores distintos que enviaron su EOF se sabe cuándo llegaron todos los esperados.

**Aggregators:** Persistir con cada mensaje es lento para el caso de los aggregators de Q3 y Q4, donde el estado son conteos de palabras guardados en buckets en disco. Por eso estos controles acumulan en memoria y hacen un checkpoint cada cierta cantidad de mensajes, dejando los acks pendientes hasta ese momento. En cada checkpoint, los buckets modificados se escriben como archivos nuevos con un número de generación, y luego se persiste el estado del cliente indicando qué generación de cada bucket es la vigente, junto con los ids procesados. En el caso de Q3_Aggregator, en cada checkpoint tambien se mandan los mensajes pendientes, ya que no necesita esperar los EOFs del cliente para ello. Si un aggregator se cae antes de persistir el estado, se siguen usando los buckets anteriores, y los nuevos (que todavía no figuraban como vigente) se descartan al iniciar nuevamente. Si se cae después de persistir, ya se usan los nuevos y los anteriores se borran.

**Q5 joiner:** Los artículos nuevos se agregan al final de un archivo hasta conocer el promedio. Para no duplicarlos si el control se cae entre la escritura y la persistencia, el estado guarda el tamaño confirmado del archivo, y al reiniciarse se trunca lo que quedó escrito de más.

**Gateway:** Es el último paso antes del cliente, y como los otros controles, puede recibir duplicados. Por eso también descarta los resultados repetidos por id y los EOF repetidos por emisor, y así cada resultado y cada fin de consulta le llega al cliente una sola vez. Cuando termina una consulta, olvida los ids de sus resultados y descarta cualquier resultado de esa consulta que llegue después (ya que solo puede ser un reenvío). Cuando terminan las 5 consultas, da de baja al cliente y descarta todo lo que llegue de él.

**Liberación de recursos:** Cuando un control termina con un cliente, borra su archivo de estado y sus archivos de datos (buckets o artículos, si tienen), y lo registra como cliente erminado. TODO

### 8.4 Casos de caídas

#### 1. Nodos Stateless (parser, word_sum, image_downloader)
- No guardan estado en disco; al recuperarse usa los ACK de Rabbit y en los message_id que van en los mensajes para que los nodos siguientes dedupliquen.
- Caen antes de publicar el resultado en la cola siguiente: El mensaje original quedó Unacked en Rabbit. Al perderse la conexión, Rabbit lo reencola en Ready, y otro worker (o el mismo cuando se levanta) lo toma y lo procesa desde cero.
- Caen después de publicar, pero antes de hacer ACK al mensaje entrante: Rabbit reenvía el mensaje entrante y se vuelve a emitir la salida con el mismo message_id. El nodo receptor si es stateful después va a detectar el ID duplicado y lo descarta.

#### 2. Nodos Stateful con Buckets (q3_aggregator, q4_aggregator)
- Acumulan palabras en RAM, vuelcan según el hash a buckets en disco cada 50.000 palabras y persisten su estado en JSON (con rename atómico) cada 1.000 mensajes antes de hacer ACK, estos son los checkpoints que mencionamos anteriormente.
- Cae con datos en RAM (antes del flush a buckets y del checkpoint): Nada fue a disco ni tuvo ACK. Al reiniciar, lee su último JSON confirmado y Rabbit le reenvía los mensajes pendientes desde ese punto.
- Cae durante o después de volcar palabras a los buckets, pero antes de actualizar el JSON: Los nuevos archivos de buckets en disco quedaron a medio escribir, o se terminaron de escribir, pero no se persistió en el JSON. Al reiniciar, lee el JSON y borra todos los buckets que no se persistieron, quedando vigente la generación anterior, ya guardada en el JSON. Al recibir los reenvíos de RabbitMQ, vuelve a escribir los nuevos archivos.
- Cae después de guardar el JSON, pero antes de enviar los ACK a RabbitMQ: Rabbit reenvía los mensajes del bloque, pero el nodo los compara contra los message_id guardados en el JSON y los descarta por duplicados (enviando solo el ACK).
- Cae después de enviar el resultado y borrar los archivos del cliente: Como conservó una marca liviana de cliente terminado, si llega algún reenvío tardío lo ignora y le hace ACK directo sin recrear todos los archivos de más arriba.

#### 3. Nodos Stateful Secuenciales / Joiners (q4_joiner, q5_joiner, word_counter)
Persisten su estado por lote recibido antes de hacer ACK a Rabbit.
- q5_joiner:
    - Cae después de un append de artículos en /new_articles, pero antes de actualizar el JSON: Al levantarse, lee el tamaño confirmado desde el JSON y trunca el archivo de artículos en /new_articles a ese tamaño exacto, eliminando el lote “a medias” antes de reprocesar lo que Rabbit envía de vuelta, ya que nunca se envio el ACK de ese batch .
    - Cae tras actualizar el JSON, pero antes del ACK: Al reiniciar, reconoce el message_id en el JSON y descarta el duplicado.
    - Cae tras recibir todos los EOF (y el promedio global), antes de terminar de emitir los artículos filtrados: Al reiniciar con todos los EOF ya registrados en el JSON, aparece de vuelta la lectura de /new_articles, se reinicia la lectura desde la línea ‘offset’ persistida en JSON, se completa el nuevo batch y se emite hacia results_group (acá el gateway deduplica por message_id) y una vez finalizada la lectura y el envío de resultados, se borra el archivo de artículos y el estado del cliente.
- q4_joiner / word_counter:
    - Acumulan conteos/resultados parciales por cliente en su JSON de estado (con escritura temporal + rename atómico) y hacen ACK después de persistir. Ante una caída antes de persistir en JSON pero después de procesar el lote y enviar el resultado, reprocesan el lote; ante una caída después de persistir y antes del ACK, deduplican por message_id. Al completar los EOF, emiten el resultado y eliminan los datos del cliente.

#### 4. Monitores
- Chequean que los nodos están vivos por UDP (PING y PONG en puerto 9000) y se controla el líder de los monitores con el algoritmo Bully también por UDP (puerto 9001).
- Cae un monitor seguidor (no líder): El monitor líder detecta la falta de PONG tras MAX_MISSED_PINGS y reinicia el contenedor. Al levantarse, el seguidor envía un ELECTION inicial, recibe ALIVE/COORDINATOR del líder actual y vuelve a responder pings sin interrumpir el resto del monitoreo.
- Cae el monitor líder:
    - Los seguidores dejan de recibir el latido COORDINATOR periódico; al vencer LEADER_TIMEOUT, el seguidor de mayor ID vivo gana la elección, se proclama nuevo líder y asume inmediatamente los PING hacia todos los contenedores (incluido el anterior líder que se cayó).
    - El nuevo líder reinicia el contenedor del ex-líder. Cuando este se levanta con el ID más alto, inicia una elección, vuelve a ser líder y el otro continúa como seguidor.
- Cae un worker justo mientras caía el monitor líder: El nuevo líder gana y después detecta que ese worker no responde PONG y lo reinicia igual; como los mensajes de ese worker quedaron Unacked en Rabbit, no se pierde ningún dato.

#### 5. Gateway

El gateway forma parte de la tolerancia a fallos del sistema:

- Responde a los heartbeats de los  monitores, por lo que puede ser reiniciado automáticamente si se cae abruptamente.
- Al volver a levantarse, el gateway purga su cola de entrada en Rabbit antes de comenzar a consumir, descartando todo tipo de mensajes que hayan quedado de clientes que ya se perdieron con la caída. Mantiene en un volumen la lista de `client_id` que están en curso. Esta lista se limpia parcialmente cuando el cliente finaliza todas sus queries o cuando se detecta el cierre de su socket.
- Si el gateway cae, al reiniciarse lee los `client_id` que habían quedado activos en `active_clients`, emite un broadcast de `ABORT_CLIENT` hacia el pipeline y vacía el registro. Los nodos *stateless* propagan el `ABORT_CLIENT` mediante broadcast hacia todas sus etapas posteriores. Los nodos *stateful* reciben el `ABORT_CLIENT`, liberan sus buffers en memoria, eliminan sus archivos persistidos en disco y registran el ID del cliente como completado.
- El sistema vuelve a un estado válido cuando se reinicia el gateway, y **se pueden volver a conectar nuevos clientes**.

## 9. Tamaño y rendimiento

Cómo escala el sistema:

- **Cantidad de clientes:** todos usan las mismas colas y el `client_id` mantiene separados sus datos. Cada control guarda su estado por cliente y lo libera cuando ese cliente termina.
- **Cantidad de datos:** los datos se procesan de a lotes y cada etapa reduce lo que pasa a la siguiente. Por ejemplo, el `word sum` envía conteos de palabras y no los abstracts completos, y cada `Q4 aggregator` envía al `Q4 joiner` solo su top 20, evitando que algún proceso necesite cargar todo en memoria.
- **Cantidad de réplicas:** A mayor cantidad de réplicas, mayor distribución del procesamiento en cada etapa, a costa de mayor cantidad de mensajes para coordinar el fin de cada etapa. 


## 10. Tareas y división entre integrantes

| Integrante | Paquetes |
|---|---|
| Pedro | `message_protocol`, `gateway`, `client`, `Word counter`, `Q5 joiner`,  `Q4 joiner`, `Monitor`, `state_storage`|
| Santiago | `Parser`, `Image downloader`, `client`, `gateway`, `Q5 joiner`, `Chaos Monkey`|
| Lucca | `Word sum`, `Q3 aggregator`, `Q4 aggregator`, `Q4 joiner`, `gateway` `middleware`, `bucket_storage`|
