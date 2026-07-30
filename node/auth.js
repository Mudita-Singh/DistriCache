const jwt = require('jsonwebtoken');

const JWT_SECRET = process.env.JWT_SECRET || 'districache-super-secret-jwt-key';
const INTERNAL_SECRET = process.env.INTERNAL_SECRET || 'districache-internal-cluster-secret';

/**
 * Generate signed JWT for client authentication
 * @param {string} clientId 
 * @param {string|number} [expiresIn='24h'] 
 * @returns {string} Signed JWT string
 */
function generateToken(clientId, expiresIn = '24h') {
  if (!clientId) throw new Error('generateToken requires a valid clientId');
  return jwt.sign({ client_id: String(clientId) }, JWT_SECRET, { expiresIn });
}

/**
 * Verify and decode client JWT
 * @param {string} token 
 * @returns {{ client_id: string }}
 */
function verifyToken(token) {
  return jwt.verify(token, JWT_SECRET);
}

/**
 * Express middleware for client route authentication (GET, SET, DELETE)
 */
function authenticateClientMiddleware(req, res, next) {
  const authHeader = req.headers['authorization'] || req.headers['x-auth-token'];
  if (!authHeader) {
    return res.status(401).json({
      error: 'Unauthorized: Missing authentication token'
    });
  }

  const token = authHeader.startsWith('Bearer ') ? authHeader.slice(7) : authHeader;

  try {
    const decoded = verifyToken(token);
    req.client_id = decoded.client_id;
    next();
  } catch (err) {
    return res.status(401).json({
      error: `Unauthorized: Invalid or expired authentication token (${err.message})`
    });
  }
}

/**
 * Express middleware for node-to-node internal replication authentication
 */
function authenticateInternalMiddleware(req, res, next) {
  const secretHeader = req.headers['x-internal-secret'];
  if (!secretHeader || secretHeader !== INTERNAL_SECRET) {
    return res.status(401).json({
      error: 'Unauthorized: Invalid or missing internal cluster secret'
    });
  }
  next();
}

module.exports = {
  JWT_SECRET,
  INTERNAL_SECRET,
  generateToken,
  verifyToken,
  authenticateClientMiddleware,
  authenticateInternalMiddleware
};
