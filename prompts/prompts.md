## Prompts Usados con IA
## Recopilación de chats

1.
"Estamos empezando la práctica de SD en Python para hacer un watermanagement. Vamos a trabajar con Sockets TCP, SQLite, Kafka, Docker y Railway. Necesito que me hagas de guía y pienses conmigo la arquitectura. No quiero que me des el código entero, quiero programarlo yo, me recuerdas con la practica 1 las funciones de sockets para el registro y autenticación de las estaciones en la Central, y cómo deberíamos estructurar el bucle principal en el servidor para soportar concurrencia sin perder el estado?"

2.
"bro como puedo comprobar que mi servidor sigue escuchando mientras atiende a varios clientes?, me puedes recordar como iba el servidor concurrente y el tema de los hilos"

3.
"Estoy implementando el módulo Monitor y el engine. El Monitor actúa como servidor de sockets para el Engine y le envía una comprobacion de estado cada sec. He creado un hilo para leer del teclado en el Engine y simular fallos (OK<->KO). Revisa la estructura de mi código, como puedo asegurarme de que si el Engine se cae o se cierra, el Monitor no muera, sino que notifique la avería (LEAK) a la Central y vuelva a ponerse a la escucha para admitir un nuevo Engine sin reiniciar el proceso?"

4.
"Te paso la implementación que he realizado del manejo de averías y actualización en SQLite en central y monitor. He probado la transición de estados LEAK <-> AVAILABLE y funciona, podrías revisar mi código para ver si detectas algún fallo de tipos en los sockets?

5.
"A nivel de código local ya tengo la comunicación socket y la base de datos funcionando. Ahora necesitamos integrar la parte de eventos con Kafka. No tengo ni idea de configurar despliegues con Docker y Railway, necesito que me guies paso a paso sobre cómo estructurar el docker-compose.yml para levantar un broker de Kafka en modo KRaft, y cómo debemos configurar los productores y consumidores en Python (kafka-python / confluent-kafka) para enviar la parte del caudal y volumen."

6.
"Tengo una duda de estructura de carpetas en el entorno local. Si renombro la carpeta raíz del proyecto para ajustar la nomenclatura a la requerida por la asignatura (UA_SD) tendría algun problema, o me renta mas hacer una carpeta UA_SD y meter todo ahí"

7.
"Dime que puntos nos quedan, mira la guia de correccion y analizame punto a punto revisa la practica por si hay algun punto que no aparece en la guia pero está en la practica y me falta"

8.
"holi, tengo que seguir con la practica a partir de este punto de la guia de correción asi que quiero que me ayudes a continuar y explicarme cada decision como y por que, dime si necesitas que te pase algo"

8.
"estoy intentando seguir, en teoria la conexion y el despliegue base ya funciona todo perfectamente, me podrias decir como desplegarlo en los ordenadores de la ua? paso a paso"

9.
"Hay diferencia práctica hay entre pasar argumentos mediante sys.argv, configurar el Start Command de Railway y leer variables de entorno con os.environ? Si configuro el Start Command con los tres argumentos que espera mi programa estaría bien no?, y asi me ahorro tener que modificar mas cosas"

10.
"Cómo tengo q configurar la ruta de SQLite y el volumen de Railway para que las estaciones registradas sigan apareciendo después de reiniciar o redesplegar la Central?"

11.
"Bro, el problema es que no sé cómo va SQLite, como lo añado al proyecto? porque se ponen tres comillas en las consultas SQL?, esq se lo he preguntado a google y me ha dado un ejemplo, necesito que me digas las extensiones para vscode y ver la base de datos desde el programa"

12.
"Me sale el error TypeError: object of type 'sqlite3.Cursor' has no len(), por que pasa esto?"

13.
"que debería hacer cada componente del proyecto y cómo se comunican entre ellos?, esque me he leido la parte del core system pero no veo como se llegan a comunicar y mantienen la concurrencia con los hilos"

14.
"como puedo repartir el trabajo con mi compañera para que no acabemos modificando los mismos archivos? dime como hacemos el reparto, tenemos que hacer ambos un pcoo de todo porque luego en la revisión pueden que me pregunten a mi sibre algo que ha hecho ella y al reves"


15.
"bro necesito que me hagas un script para probar el despliegue entero en la ua, estamos con los 2 ordenadores uno tiene que ser fo y otro monitor/engine, necesito que me hagas un script con la creación de los contenedores"




16.
me puedes dar la guia de desplieuge que hicimos el otro dia para poder meterlo al repositorio, el profesor necesita que se lo pongamos para que el sepa como va

17.
"Necesito que me hagas un readme y una guia de despliegue con todo lo que hemos hecho, luego te reviso y te voy guiando, empieza a partir de mi estructura, quiero que sigas mi punto de arquitercutra y de explicaicon del proyecto"

18.
"si se cae el engine mientras riega, como hago para que no se pierda lo regado y lo mande al volver?, me guardo una global y luego envio la peticion con un mensaje que guarde el resultado del riego o como lo harias tu"


19.
"el punto del session.timeout.ms del consumidor de caudal no lo entiendo, por que tarda 44 segundos cuando riego 45 segundos?"

20.
"hazme una tabla de cuando tengo que reiniciar todo y cuando solo un contenedor, hazme un resumen de docker otra vez"

21.
"con el wifi de la uni no me conecta a railway pero con otra red si, entonces como vamos a hacer el despliegue en los ordenadores de la ua? o al ir por cable lan si que dejara?"

22.
"hazme un resumen de los puntos que me faltan y como resolverlos, ordenamelos por orden de prioridad y urgencia por la guia de despliegue porque si no despliega es un 0"

23.
"bro, cuando hago una consulta con cursor.execute(), que es exactamente lo que devuelve? porque estoy intentando comprobar si existe una estacion antes de insertarla y no termino de entender cuando tengo que usar fetchone(), fetchall() o rowcount."

24.
"Si al arrancar la central pongo todas las estaciones como Disconnected, entonces cuando una estacion se vuelva a autenticar tengo que actualizar su estado a Available, hasta ahi bien pero no entiendo como entiendo como hacer que el parametro que le paso se distinga cuando quiero hacer aut o registrar si paso la id sola como lo hago, concateno el mensaje dependiendo de si esta o no esta o como "

25.
"bro voy a revisar la practica con la guia de correccion y los puntos que me diste el otro dia que me faltan, dime pasos para comprobar cada requisito y asi tacho las partes que me quedan.

26.
"Cuando hago docker attach a fo01 no veo el menu directamente y tengo que pulsar Enter, esperando una entrada, no se si es asi y se han cargado antes el menu o puede ser un problema de como Docker conecta la terminal al contenedor?"

27.
"Como hago para conectar la interfaz a railway, necesito conectarla cuanto antes que no tengo tiempo y voy muy justo, dime paso a paso como hacerlo desde railway"

28.
"Vamos a empezar la practica 2, me puedes guiar paso a paso explicando los conceptos como hicimos en la practica anterior? ten en cuenta el master actual de github. Hazme un resumen de la practica, se que hacemos cosas de seguridad y un panel con node pero no se nada mas. Dime como empiezo y hazme una tabla de los cambios parte por parte para ver como quedara la estructura final, hazme una tabla de fases para ir programando yo y cuando me quede atascado en algo te digo la fase y me revisas la rama para que sepas como voy. Sobre los sockets seguros no se nada, solo se que tengo que hacer un wrap antes y ya. Todo lo que haga tiene que cumplir el dibujo del pdf"

29.
"si hago el monitor con menu, como voy a hacer que el socket monitor-engine comunique el estado todo el rato? no seria comodo que mientras intento usar una opcion del menu me salga "Engine responde: OK", revisa como lo pide la practica. Yo habia pensado en hacer otro hilo para que cada hilo tenga una tarea, un compañero me ha dicho que lo puedo hacer con topic pero no se cual es mejor, me peudes explciar las diferencias que hay entre una y otra en este contexto"

30.
"necesito que me expliques el sistema de cifrado simetrico, el profesor ha dicho que es importante que le justifiquemso bien esta decision, que el año pasado todos usaron fernet pero no saben porque. Necesito que me hagas una tabla comparativa de los modelso que aparecen en el pfd de seguridad que te paso y me expliques las diferencias, el por que los descartarias con sus pros y contras. Ten en cuenta el contexto del proyecto para ayudarme a entender los conceptos porque no tengo ni idea de cifrados ni certificados"

31.
"quiero un resumen de las decisiones de arquitectura que tengo que tomar, con las opciones que ha y sus alternativas. Tengo que cumplir con todo lo de la practica y los bloques de la guia (despliegue, escalabilidad, funcionamiento base, seguridad, resiliencia y general). Las decisiones las tengo que tomar yo y entender el porque de cada una. Usa solo lo de los enunciados y ejemplos que te he pasado, que me dijiste fernet cuando ni aparece en la diapositiva de teoria y hoy le he dicho al profesor que si salia. Todo lo que hemos ido haciendo te lo he ido explicando y lo has ido metiendo al handoff.md para asi no perder contexto del proyecto. Hazme una tabla de decisiones pendientes por tomar y sus opciones con las alternativas, leugo yo te diré las que elijo y disctimos el porque usarla o no"

32.
"necesito que me vuelvas a explicar el sistema de cifrado porque le he dicho a mi profesor que hemos empezado la parte de cifrado con fernet y no le ha gustado mi justificación, tambien me ha dicho que fernet no aparece en lso pdfs de teoria, y que si lo uso en el dia de la revision voy a tener que justificarlo bien, vuelve a hacerme una tabla comparativa usando SOLO los sistemas que aparecen en el pdf, no uses nada que no aparezca en el contenido de la asignatura"

33.
"sabiendo estos pros y contras me recomiendas cambiar todo el cifrado de mi proyecto??, por que la justificacion de usar fernet es ahorrarnos la implmentacion de nonce por sus funciones ya implmentadas de la libreria Fernet pero mi profesor me dijo que esto no nos deberia hacer falta, pero de todas formas me estas diciendo que con aes-gcm voy a tener que implementas un os.random para controlar yo el nonce, explicate mejor. Los cifrados que se descartan en teoria pasamos de ellos, vamos a centrarnos en fernet y aes 265gcm y asi decido si cambio el cifrado o no"

34.
"y si dejamos fernet, cual seria la justificacion de usarlo y no usar otros? explicamelo como si fuera la defensa, porque realmente los 2 sirven y fernet es mas comodo. Si me lo justificas bien nos quedamos con fernet y si no cambiamos a aes 256 gcm. explicame lo que hacia gcm en profundidad?"

35.
"como puedo separar api_central de central? si separamos api_central no entiendo que va a hacer central, ser la encargada de la base de datos y confirmar autenticaciones? si la base de datos se queda en wm_central.py, como transporta api_central la informacion de un get o un put? segun el core system los unicos que se relacionan a la base de datos son wm_central y wm_registry, y api_central se encarga de las apps externas y del front con api rest no?. Es que yo habia implementado api-centra dentro de wm_central.py asi que cuando he leido que se tiene que apagar independientemente sin perjudicar al resto de servicios he entendido que api_central va fuera de central y luego tiene una conexion con central, realmente es sacar las funcionalidades y arreglar conexiones de ruta y todo perfecto no?"

36.
"por que me recomiendas hacer el WM_Registry en node.js???, no entiendo porque quieres que cambie mi codigo, la unica recomendacion de node es el front, para que quieres que cambie mi codigo?, va a dar algun problema en el futuro? o voy a necesitar node en algun momento para el tema de seguridad??"

37.
"una duda, me acabas de decir que estamos en la fase 8 para completar docker y despliegue, pero docker es la parte de victoria no? por que me estas diciendo que lo haga yo? estoy viendo la 8.1 y no me entero de nada. Por que no podemos dejar 0.0.0.0 si es lo que teniamos antes y funcionaba? y lo del socket doble no se por que me lo recomiendas, explicame que hace cada cosa del 8.1, por que por lo que estoy viendo es por comprobaciones de iPV4 e IPV6 pero eso no sale de nada nuevo de todo lo que habiamos hecho antes, por lo que no sería necesario ahcer estos cambios, explicame por que crees que es necesario hacerlos"

38.
"revisa el main actual y la informacion del chat p2 con los handoff y la memoria que te he ido haciendo para hacerme el readme y el despliegue, manteniendo la estructura que tenian, añademe la parte nueva del cloud, el menu de ws_w y ws_registry, el nuevo menu de monitor, el tema de como se realcionan entre si(con https, tls, con cifrado fernet en kafka), explica las opciones del nuevo script, explica el flujo de autenticacion de opcion 1 y opcion 3 del menu, explcia el tema de que los secretos.env se hará atraves de drive o usb por tema de seguridad (explicame tb las claves que estan en variables de entorno). Haz un punto tambbien de parametros de cada modulo y asi se ve que hemos parametrizado todo y que no hay nada fijo, que funciona todo por argumentos y variables de entorno. Explcia el despliegue con las opciones -Modo ws y -Modo fo con todas sus opciones del scritp, no cambies la estructura, añade los nuevos ficheros que intervienen en el despliegue, . Si crees que me falta algo mas por añadir en algun punto o crear un punto mas me dices y vemos donde lo añadimos "



