//cargo libreria
const express = require("express");
//creo servidor web
const app = express();

//parametros desde fuera con valores por defecto para local
//PORT es de Railwat
//3000 para pruebas locales
const PUERTO = process.env.PORT || 3000;
//leemos variable de entrono, si no existe usamos localhost:8080
//en railway será la url de la central
const API_CENTRAL = process.env.API_CENTRAL || "http://localhost:8080";

//le digo al panel donde esta API_Central
//asi la direccion no está fija
app.get("/config.js", (req, res) => {
  res.type("application/javascript");
  res.send(`var API = "${API_CENTRAL}";`);
});

//enviamos si es un fichero de la carpeta public
app.use(express.static(__dirname + "/public"));

app.listen(PUERTO, () => {
  console.log(`[FRONT] Panel disponible en http://localhost:${PUERTO}`);
  console.log(`[FRONT] Usando API_Central en ${API_CENTRAL}`);
});