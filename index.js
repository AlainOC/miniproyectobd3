require('dotenv').config();
const path = require('path');
const http = require('http');
const express = require('express');
const cors = require('cors');
const { Pool } = require('pg');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const { Server } = require('socket.io');

// ============================================================================
// CONFIGURACIÓN INICIAL Y CONEXIÓN A POSTGRESQL (RENDER)
// ============================================================================
const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST', 'PUT', 'DELETE'],
  },
});

const PORT = process.env.PORT || 3000;
const JWT_SECRET =
  process.env.JWT_SECRET ||
  (process.env.NODE_ENV === 'production' ? '' : 'community360_dev_secret_key');

if (!JWT_SECRET) {
  throw new Error('JWT_SECRET es obligatorio en producción.');
}

function prepararDatabaseUrl(databaseUrl) {
  if (!databaseUrl || /[?&]uselibpqcompat=/i.test(databaseUrl)) {
    return databaseUrl;
  }

  return databaseUrl.replace(
    /([?&])sslmode=(prefer|require|verify-ca)(?=&|$)/i,
    '$1uselibpqcompat=true&sslmode=$2'
  );
}

const pool = new Pool({
  connectionString: prepararDatabaseUrl(process.env.DATABASE_URL),
  ssl: {
    rejectUnauthorized: false,
  },
});

// Middlewares globales
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ============================================================================
// INICIALIZACIÓN DE USUARIO ADMIN POR DEFECTO
// ============================================================================
async function asegurarUsuarioAdmin(username, password, variableEntorno, opcional = false) {
  const { rows } = await pool.query(
    'SELECT id FROM admin_usuarios WHERE username = $1 LIMIT 1',
    [username]
  );

  if (rows.length > 0) {
    console.log(`✓ Usuario administrador "${username}" verificado en admin_usuarios.`);
    return;
  }

  if (!password) {
    if (opcional) {
      console.warn(
        `${variableEntorno} no está configurado; no se creó el usuario "${username}".`
      );
      return;
    }
    throw new Error(`${variableEntorno} es obligatorio para crear el usuario "${username}".`);
  }

  const passwordHash = await bcrypt.hash(password, 10);
  await pool.query(
    `INSERT INTO admin_usuarios (username, password_hash)
     VALUES ($1, $2)
     ON CONFLICT (username) DO NOTHING`,
    [username, passwordHash]
  );
  console.log(`✓ Usuario administrador "${username}" creado automáticamente.`);
}

async function inicializarAdmin() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS admin_usuarios (
      id SERIAL PRIMARY KEY,
      username VARCHAR(100) UNIQUE NOT NULL,
      password_hash TEXT NOT NULL
    );
  `);

  await asegurarUsuarioAdmin('admin', process.env.ADMIN_DEFAULT_PASSWORD, 'ADMIN_DEFAULT_PASSWORD');
  await asegurarUsuarioAdmin(
    'lizandro.reyes',
    process.env.LIZANDRO_REYES_PASSWORD,
    'LIZANDRO_REYES_PASSWORD',
    true
  );
}

// ============================================================================
// MIDDLEWARE DE AUTENTICACIÓN JWT
// ============================================================================
function verificarToken(req, res, next) {
  const authHeader = req.headers['authorization'];
  if (!authHeader || !authHeader.startsWith('Bearer ')) {
    return res.status(401).json({
      error: 'Acceso denegado. Token no proporcionado o formato inválido.',
    });
  }

  const token = authHeader.split(' ')[1];
  try {
    const decoded = jwt.verify(token, JWT_SECRET);
    req.usuario = decoded;
    next();
  } catch (error) {
    return res.status(403).json({
      error: 'Token inválido o expirado.',
    });
  }
}

// ============================================================================
// FUNCIÓN REUTILIZABLE PARA OBTENER DATOS DEL DASHBOARD
// ============================================================================
async function obtenerDatosTiempoReal() {
  const queryRecientes = `
    SELECT
      u.alias,
      i.id_interaccion,
      i.id_usuario,
      i.id_ubicacion,
      ub.pais,
      ub.ciudad,
      i.timestamp,
      i.canal,
      i.tipo,
      i.tema,
      i.sentimiento::float AS sentimiento,
      i.detalles->>'texto' AS texto,
      i.detalles->>'dispositivo' AS dispositivo,
      COALESCE((i.detalles->>'reacciones_recibidas')::int, 0) AS reacciones_recibidas,
      COALESCE(i.detalles->'etiquetas', '[]'::jsonb) AS etiquetas
    FROM interacciones i
    LEFT JOIN usuarios u ON i.id_usuario = u.id_usuario
    LEFT JOIN ubicaciones ub ON i.id_ubicacion = ub.id_ubicacion
    ORDER BY i.timestamp DESC
    LIMIT 20;
  `;

  const [
    kpisInteraccionesRes,
    actividadPorDiaRes,
    porCanalRes,
    porTemaRes,
    porTipoRes,
    sentimientoPorTemaRes,
    interaccionesRecientesRes,
  ] = await Promise.all([
    pool.query(`
      SELECT
        COUNT(*)::int AS total_interacciones,
        COALESCE(ROUND(AVG(sentimiento)::numeric, 2), 0)::float AS sentimiento_promedio
      FROM interacciones;
    `),
    pool.query(`
      WITH ultima_interaccion AS (
        SELECT MAX("timestamp")::date AS fecha
        FROM interacciones
      ),
      periodo AS (
        SELECT
          CASE
            WHEN fecha >= CURRENT_DATE - 6 THEN CURRENT_DATE
            ELSE COALESCE(fecha, CURRENT_DATE)
          END AS fecha_fin,
          COALESCE(fecha >= CURRENT_DATE - 6, TRUE) AS periodo_actual
        FROM ultima_interaccion
      ),
      dias AS (
        SELECT
          (periodo.fecha_fin - offsets.n)::date AS fecha,
          periodo.fecha_fin,
          periodo.periodo_actual
        FROM periodo
        CROSS JOIN generate_series(0, 6) AS offsets(n)
      )
      SELECT
        TO_CHAR(d.fecha, 'YYYY-MM-DD') AS fecha,
        COUNT(i.id_interaccion)::int AS total,
        TO_CHAR(d.fecha_fin, 'YYYY-MM-DD') AS fecha_fin,
        d.periodo_actual
      FROM dias d
      LEFT JOIN interacciones i
        ON i."timestamp" >= d.fecha::timestamptz
        AND i."timestamp" < (d.fecha + 1)::timestamptz
      GROUP BY d.fecha, d.fecha_fin, d.periodo_actual
      ORDER BY d.fecha;
    `),
    pool.query(`
      SELECT canal, COUNT(*)::int AS total
      FROM interacciones
      GROUP BY canal
      ORDER BY total DESC;
    `),
    pool.query(`
      SELECT tema, COUNT(*)::int AS total
      FROM interacciones
      GROUP BY tema
      ORDER BY total DESC;
    `),
    pool.query(`
      SELECT tipo, COUNT(*)::int AS total
      FROM interacciones
      GROUP BY tipo
      ORDER BY total DESC;
    `),
    pool.query(`
      SELECT
        tema,
        COALESCE(ROUND(AVG(sentimiento)::numeric, 2), 0)::float AS sentimiento_promedio
      FROM interacciones
      GROUP BY tema
      ORDER BY sentimiento_promedio DESC;
    `),
    pool.query(queryRecientes),
  ]);

  const iKpis = kpisInteraccionesRes.rows[0] || {
    total_interacciones: 0,
    sentimiento_promedio: 0,
  };

  return {
    total_interacciones: Number(iKpis.total_interacciones),
    sentimiento_promedio: Number(iKpis.sentimiento_promedio),
    actividad_periodo_actual:
      actividadPorDiaRes.rows[0]?.periodo_actual ?? true,
    actividad_por_dia: actividadPorDiaRes.rows.map((row) => ({
      fecha: row.fecha,
      total: Number(row.total),
    })),
    por_canal: porCanalRes.rows,
    por_tema: porTemaRes.rows,
    por_tipo: porTipoRes.rows,
    sentimiento_por_tema: sentimientoPorTemaRes.rows.map((row) => ({
      tema: row.tema,
      sentimiento_promedio: Number(row.sentimiento_promedio),
    })),
    interacciones_recientes: interaccionesRecientesRes.rows,
  };
}

async function obtenerDatosHistoricos() {
  const [usuariosRes, paisesRes] = await Promise.all([
    pool.query(`
      SELECT
        COUNT(*)::int AS total_usuarios,
        COUNT(*) FILTER (WHERE LOWER(TRIM(estatus)) = 'activo')::int AS usuarios_activos,
        COUNT(*) FILTER (WHERE LOWER(TRIM(estatus)) = 'en_riesgo')::int AS usuarios_en_riesgo,
        COALESCE(
          ROUND(
            100.0 * COUNT(*) FILTER (WHERE LOWER(TRIM(consentimiento_datos)) = 'si')
            / NULLIF(COUNT(*), 0),
            2
          ),
          0
        )::float AS porcentaje_consentimiento
      FROM usuarios;
    `),
    pool.query(`
      SELECT
        ub.pais,
        COUNT(*)::int AS total,
        AVG(ub.latitud)::float AS latitud,
        AVG(ub.longitud)::float AS longitud
      FROM usuarios u
      JOIN ubicaciones ub ON ub.id_ubicacion = u.id_ubicacion
      WHERE u.id_ubicacion IS NOT NULL
        AND NULLIF(TRIM(ub.pais), '') IS NOT NULL
      GROUP BY ub.pais
      ORDER BY total DESC, ub.pais ASC;
    `),
  ]);

  const usuarios = usuariosRes.rows[0] || {};
  return {
    total_usuarios: Number(usuarios.total_usuarios || 0),
    usuarios_activos: Number(usuarios.usuarios_activos || 0),
    usuarios_en_riesgo: Number(usuarios.usuarios_en_riesgo || 0),
    porcentaje_consentimiento: Number(usuarios.porcentaje_consentimiento || 0),
    usuarios_por_pais: paisesRes.rows.map((row) => ({
      pais: row.pais,
      total: Number(row.total),
      latitud: row.latitud === null ? null : Number(row.latitud),
      longitud: row.longitud === null ? null : Number(row.longitud),
    })),
  };
}

// ============================================================================
// RUTAS DE AUTENTICACIÓN
// ============================================================================
app.post('/api/login', async (req, res) => {
  const { username, password } = req.body || {};

  if (
    typeof username !== 'string' ||
    typeof password !== 'string' ||
    !username.trim() ||
    !password
  ) {
    return res.status(400).json({
      error: 'Debes proporcionar username y password.',
    });
  }

  try {
    const usernameNormalizado = username.trim().toLowerCase();
    const usernameAdmin =
      usernameNormalizado === 'lizandro.reyes@utmetropolitana.edu.mx'
        ? 'lizandro.reyes'
        : usernameNormalizado;
    const { rows } = await pool.query(
      'SELECT id, username, password_hash FROM admin_usuarios WHERE username = $1 LIMIT 1',
      [usernameAdmin]
    );

    if (rows.length === 0) {
      return res.status(401).json({ error: 'Credenciales inválidas.' });
    }

    const admin = rows[0];
    const passwordValido = await bcrypt.compare(password, admin.password_hash);

    if (!passwordValido) {
      return res.status(401).json({ error: 'Credenciales inválidas.' });
    }

    const token = jwt.sign(
      { id: admin.id, username: admin.username },
      JWT_SECRET,
      { expiresIn: '8h' }
    );

    return res.json({
      token,
      usuario: {
        id: admin.id,
        username: admin.username,
      },
    });
  } catch (error) {
    console.error('Error en POST /api/login:', error.message);
    return res.status(500).json({ error: 'Error interno del servidor.' });
  }
});

// ============================================================================
// DASHBOARDS: REST histórico y carga inicial de datos en vivo (JWT)
// ============================================================================
app.get('/api/dashboard/historico', verificarToken, async (req, res) => {
  try {
    const datos = await obtenerDatosHistoricos();
    return res.json(datos);
  } catch (error) {
    console.error('Error en GET /api/dashboard/historico:', error.message);
    return res.status(500).json({ error: 'Error al obtener datos históricos.' });
  }
});

app.get('/api/dashboard/tiempo-real', verificarToken, async (req, res) => {
  try {
    const datos = await obtenerDatosTiempoReal();
    return res.json(datos);
  } catch (error) {
    console.error('Error en GET /api/dashboard/tiempo-real:', error.message);
    return res.status(500).json({ error: 'Error al obtener métricas en tiempo real.' });
  }
});

// ============================================================================
// CRUD DE INTERACCIONES (PROTEGIDO CON JWT)
// ============================================================================
app.get('/api/interacciones', verificarToken, async (req, res) => {
  try {
    const { rows } = await pool.query(`
      SELECT
        i.*,
        u.alias,
        ub.pais,
        ub.ciudad
      FROM interacciones i
      LEFT JOIN usuarios u ON i.id_usuario = u.id_usuario
      LEFT JOIN ubicaciones ub ON i.id_ubicacion = ub.id_ubicacion
      ORDER BY i.timestamp DESC
      LIMIT 50;
    `);
    return res.json(rows);
  } catch (error) {
    console.error('Error en GET /api/interacciones:', error.message);
    return res.status(500).json({ error: 'Error al listar interacciones.' });
  }
});

function normalizarEtiquetas(etiquetas) {
  if (Array.isArray(etiquetas)) {
    return etiquetas.map((t) => String(t).trim()).filter(Boolean);
  }
  if (typeof etiquetas === 'string' && etiquetas.trim() !== '') {
    return etiquetas
      .split('|')
      .map((t) => t.trim())
      .filter(Boolean);
  }
  return [];
}

app.post('/api/interacciones', verificarToken, async (req, res) => {
  const {
    id_interaccion,
    id_usuario,
    id_ubicacion = null,
    timestamp,
    canal,
    tipo,
    tema = null,
    sentimiento,
    detalles: detallesBody,
  } = req.body;

  if (!id_usuario || !canal || !tipo || sentimiento === undefined) {
    return res.status(400).json({
      error:
        'Campos obligatorios faltantes: id_usuario, canal, tipo y sentimiento.',
    });
  }

  const detallesEntrada =
    detallesBody && typeof detallesBody === 'object' ? detallesBody : {};

  const texto =
    detallesEntrada.texto !== undefined
      ? detallesEntrada.texto
      : req.body.texto !== undefined
        ? req.body.texto
        : null;

  const idioma =
    detallesEntrada.idioma !== undefined
      ? detallesEntrada.idioma
      : req.body.idioma !== undefined
        ? req.body.idioma
        : 'es';

  const dispositivo =
    detallesEntrada.dispositivo !== undefined
      ? detallesEntrada.dispositivo
      : req.body.dispositivo !== undefined
        ? req.body.dispositivo
        : null;

  const reaccionesRecibidas =
    detallesEntrada.reacciones_recibidas !== undefined
      ? Number(detallesEntrada.reacciones_recibidas)
      : req.body.reacciones_recibidas !== undefined
        ? Number(req.body.reacciones_recibidas)
        : 0;

  const etiquetasRaw =
    detallesEntrada.etiquetas !== undefined
      ? detallesEntrada.etiquetas
      : req.body.etiquetas;
  const etiquetasArray = normalizarEtiquetas(etiquetasRaw);

  const longitudRaw =
    detallesEntrada.longitud_texto !== undefined
      ? detallesEntrada.longitud_texto
      : req.body.longitud_texto;
  const longitudTexto =
    longitudRaw !== undefined && longitudRaw !== null
      ? Number(longitudRaw)
      : texto
        ? String(texto).length
        : 0;

  const nuevoId = id_interaccion || 'INT-' + Date.now().toString().slice(-6);

  const detallesObj = {
    texto,
    longitud_texto: longitudTexto,
    reacciones_recibidas: reaccionesRecibidas,
    idioma,
    dispositivo,
    etiquetas: etiquetasArray,
  };

  try {
    const query = `
      INSERT INTO interacciones (
        id_interaccion, id_usuario, id_ubicacion, timestamp, canal, tipo, tema, sentimiento, detalles
      )
      VALUES (
        $1, $2, $3, COALESCE($4::timestamptz, NOW()), $5, $6, $7, $8, $9::jsonb
      )
      RETURNING *;
    `;

    const { rows } = await pool.query(query, [
      nuevoId,
      id_usuario,
      id_ubicacion !== undefined && id_ubicacion !== '' ? id_ubicacion : null,
      timestamp || null,
      canal,
      tipo,
      tema,
      Number(sentimiento),
      JSON.stringify(detallesObj),
    ]);

    const datosActualizados = await obtenerDatosTiempoReal();
    io.emit('actualizar_interacciones', datosActualizados);

    return res.status(201).json({
      mensaje: 'Interacción creada exitosamente.',
      interaccion: rows[0],
    });
  } catch (error) {
    console.error('Error en POST /api/interacciones:', error.message);
    return res.status(500).json({
      error: 'Error al crear la interacción.',
      detalle: error.message,
    });
  }
});

app.put('/api/interacciones/:id', verificarToken, async (req, res) => {
  const { id } = req.params;
  const {
    canal = null,
    tipo = null,
    tema = null,
    sentimiento = null,
    id_ubicacion = null,
    detalles: detallesBody,
  } = req.body;

  const detallesEntrada =
    detallesBody && typeof detallesBody === 'object' ? detallesBody : {};
  const detallesPatch = {};

  const camposDetalles = [
    'texto',
    'longitud_texto',
    'reacciones_recibidas',
    'idioma',
    'dispositivo',
    'etiquetas',
  ];

  for (const campo of camposDetalles) {
    if (Object.prototype.hasOwnProperty.call(detallesEntrada, campo)) {
      detallesPatch[campo] = detallesEntrada[campo];
    } else if (Object.prototype.hasOwnProperty.call(req.body, campo)) {
      detallesPatch[campo] = req.body[campo];
    }
  }

  if (
    Object.prototype.hasOwnProperty.call(detallesPatch, 'texto') &&
    !Object.prototype.hasOwnProperty.call(detallesPatch, 'longitud_texto')
  ) {
    detallesPatch.longitud_texto = detallesPatch.texto
      ? String(detallesPatch.texto).length
      : 0;
  }

  if (Object.prototype.hasOwnProperty.call(detallesPatch, 'reacciones_recibidas')) {
    detallesPatch.reacciones_recibidas = Number(detallesPatch.reacciones_recibidas);
  }

  if (Object.prototype.hasOwnProperty.call(detallesPatch, 'etiquetas')) {
    detallesPatch.etiquetas = normalizarEtiquetas(detallesPatch.etiquetas);
  }

  try {
    const query = `
      UPDATE interacciones
      SET
        canal = COALESCE($1, canal),
        tipo = COALESCE($2, tipo),
        tema = COALESCE($3, tema),
        sentimiento = COALESCE($4, sentimiento),
        id_ubicacion = COALESCE($5, id_ubicacion),
        detalles = COALESCE(detalles, '{}'::jsonb) || $6::jsonb
      WHERE id_interaccion = $7
      RETURNING *;
    `;

    const values = [
      canal,
      tipo,
      tema,
      sentimiento !== null && sentimiento !== undefined ? Number(sentimiento) : null,
      id_ubicacion !== null && id_ubicacion !== undefined ? id_ubicacion : null,
      JSON.stringify(detallesPatch),
      id,
    ];

    const { rows } = await pool.query(query, values);

    if (rows.length === 0) {
      return res.status(404).json({ error: 'Interacción no encontrada.' });
    }

    const datosActualizados = await obtenerDatosTiempoReal();
    io.emit('actualizar_interacciones', datosActualizados);

    return res.json({
      mensaje: 'Interacción actualizada exitosamente.',
      interaccion: rows[0],
    });
  } catch (error) {
    console.error('Error en PUT /api/interacciones/:id:', error.message);
    return res.status(500).json({
      error: 'Error al actualizar la interacción.',
      detalle: error.message,
    });
  }
});

app.delete('/api/interacciones/:id', verificarToken, async (req, res) => {
  const { id } = req.params;

  try {
    const { rows } = await pool.query(
      'DELETE FROM interacciones WHERE id_interaccion = $1 RETURNING *',
      [id]
    );

    if (rows.length === 0) {
      return res.status(404).json({ error: 'Interacción no encontrada.' });
    }

    const datosActualizados = await obtenerDatosTiempoReal();
    io.emit('actualizar_interacciones', datosActualizados);

    return res.json({
      mensaje: 'Interacción eliminada exitosamente.',
      interaccion: rows[0],
    });
  } catch (error) {
    console.error('Error en DELETE /api/interacciones/:id:', error.message);
    return res.status(500).json({
      error: 'Error al eliminar la interacción.',
      detalle: error.message,
    });
  }
});

// ============================================================================
// SOCKET.IO EN TIEMPO REAL
// ============================================================================
io.use((socket, next) => {
  const token = socket.handshake.auth && socket.handshake.auth.token;
  if (!token) {
    return next(new Error('Token no proporcionado.'));
  }

  try {
    socket.usuario = jwt.verify(token, JWT_SECRET);
    return next();
  } catch (error) {
    return next(new Error('Token inválido o expirado.'));
  }
});

io.on('connection', async (socket) => {
  console.log(`Cliente conectado vía Socket.io: ${socket.id}`);

  try {
    const datosActuales = await obtenerDatosTiempoReal();
    socket.emit('actualizar_interacciones', datosActuales);
  } catch (error) {
    console.error('Error al emitir datos iniciales por Socket.io:', error.message);
  }

  socket.on('disconnect', () => {
    console.log(`Cliente desconectado: ${socket.id}`);
  });
});

// ============================================================================
// ARRANQUE DEL SERVIDOR
// ============================================================================
async function iniciarServidor() {
  await inicializarAdmin();
  server.listen(PORT, () => {
    console.log(`Servidor Community 360 escuchando en el puerto ${PORT}.`);
  });
}

iniciarServidor().catch(async (error) => {
  console.error('Error al iniciar el servidor Community 360:', error.message);
  await pool.end();
  process.exitCode = 1;
});
