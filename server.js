// Serveur Express complet avec upload/download via GridFS
import { createRequire } from 'module';
const require = createRequire(import.meta.url);
const cors = require('cors');
const dotenv = require('dotenv');
const mongoose = require('mongoose');
const multer = require('multer');
const fs = require('fs');
const path = require('path');
// charger les variables d'environnement
dotenv.config();
import { Readable } from "stream";
import { ObjectId } from "mongodb";

// charger express de manière dynamique pour éviter les soucis d'interop
let express;
(async () => {
  const mod = await import('express');
  express = mod.default || mod;

  // Tout le reste du serveur doit démarrer après l'import d'express
  startServer(express);
})();

// wrapper qui contient le reste de la logique et démarre le serveur
function startServer(express) {
  const app = express();
  app.use(cors());
  app.use(express.json());

  const PORT = process.env.PORT || 10000;
  const MONGO_URI = process.env.MONGO_URI || "mongodb://127.0.0.1:27017/biblio";

  // utilitaires de validation
  const VALID_FILIERES = ["medecine", "pharmacie"];
  const validFiliere = (f) => VALID_FILIERES.includes(String(f).toLowerCase());
  const validAnnee = (a) => {
    const n = Number(a);
    return Number.isInteger(n) && n >= 1 && n <= 8;
  };

  // GridFS/connexion
  let gfsBucket;

  // dossier local de sauvegarde (fallback / copie)
  const UPLOADS_DIR = path.join(process.cwd(), 'uploads');
  if (!fs.existsSync(UPLOADS_DIR)) fs.mkdirSync(UPLOADS_DIR, { recursive: true });
  const METADATA_FILE = path.join(UPLOADS_DIR, 'metadata.json');
  const loadLocalMetadata = () => {
    try {
      if (!fs.existsSync(METADATA_FILE)) return [];
      const s = fs.readFileSync(METADATA_FILE, 'utf8');
      return JSON.parse(s || '[]');
    } catch (e) {
      console.error('Erreur lecture metadata local:', e);
      return [];
    }
  };
  const saveLocalMetadata = (arr) => {
    try {
      fs.writeFileSync(METADATA_FILE, JSON.stringify(arr, null, 2));
    } catch (e) {
      console.error('Erreur écriture metadata local:', e);
    }
  };

  mongoose.connect(MONGO_URI)
    .then(() => {
      const db = mongoose.connection.db;
      gfsBucket = new mongoose.mongo.GridFSBucket(db, { bucketName: 'uploads' });
      console.log('MongoDB connected, GridFSBucket ready');
    })
    .catch(err => {
      console.error('MongoDB connection error:', err);
    });

  // Multer en mémoire (buffers)
  const storage = multer.memoryStorage();
  const upload = multer({
    storage,
    limits: { fileSize: 200 * 1024 * 1024 } // 200 MB
  });

  // upload route
  app.post("/api/upload", upload.single("file"), async (req, res) => {
    try {
      if (!gfsBucket) return res.status(500).json({ error: "Bucket non initialisé" });

      if (!req.file) return res.status(400).json({ error: "Aucun fichier fourni (champ 'file')" });

      const { filiere, annee, title, author } = req.body;
      if (!validFiliere(filiere)) return res.status(400).json({ error: "Filière invalide" });
      if (!validAnnee(annee)) return res.status(400).json({ error: "Année invalide (1-8)" });

      const readStream = Readable.from(req.file.buffer);
      const contentType = req.file.mimetype || "application/octet-stream";
      const filename = req.file.originalname;

      const uploadStream = gfsBucket.openUploadStream(filename, {
        metadata: {
          filiere: String(filiere).toLowerCase(),
          annee: Number(annee),
          originalName: req.file.originalname,
          title: title || req.file.originalname,
          author: author || null,
          uploadedBy: "Loic Nikiema"
        },
        contentType
      });

      // tenter upload GridFS si disponible
      if (gfsBucket) {
        readStream.pipe(uploadStream)
          .on("error", (err) => {
            console.error("Erreur upload:", err);
            if (!res.headersSent) res.status(500).json({ error: "Erreur durant l'upload" });
          })
          .on("finish", () => {
            // sauvegarde locale (copie) pour redondance
            try {
              const localName = `${Date.now()}-${Math.round(Math.random()*1e9)}-${filename}`;
              const localPath = path.join(UPLOADS_DIR, localName);
              fs.writeFile(localPath, req.file.buffer, (e) => { if (e) console.error('Erreur écriture copie locale:', e); });
              // mettre à jour metadata local
              const meta = loadLocalMetadata();
              meta.push({ id: uploadStream.id.toString(), filename, originalName: req.file.originalname, filePath: localPath, filiere: String(filiere).toLowerCase(), annee: Number(annee), title: title || req.file.originalname, author: author || null, uploadDate: new Date() });
              saveLocalMetadata(meta);
            } catch (e) {
              console.error('Erreur sauvegarde locale après GridFS:', e);
            }

            res.status(201).json({
              message: "Fichier uploadé",
              fileId: uploadStream.id.toString(),
              filename,
              filiere,
              annee
            });
          });
      } else {
        // fallback : sauvegarder sur disque local et stocker metadata
        try {
          const genId = new ObjectId().toString();
          const localName = `${Date.now()}-${Math.round(Math.random()*1e9)}-${filename}`;
          const localPath = path.join(UPLOADS_DIR, localName);
          fs.writeFileSync(localPath, req.file.buffer);
          const meta = loadLocalMetadata();
          meta.push({ id: genId, filename, originalName: req.file.originalname, filePath: localPath, filiere: String(filiere).toLowerCase(), annee: Number(annee), title: title || req.file.originalname, author: author || null, uploadDate: new Date() });
          saveLocalMetadata(meta);
          res.status(201).json({ message: 'Fichier uploadé (local)', fileId: genId, filename, filiere, annee });
        } catch (e) {
          console.error('Erreur fallback disque:', e);
          res.status(500).json({ error: 'Erreur durant l enregistrement local' });
        }
      }

    } catch (err) {
      console.error(err);
      res.status(500).json({ error: "Erreur serveur" });
    }
  });

  // list route
  app.get("/api/docs", async (req, res) => {
    try {
      if (!gfsBucket) return res.status(500).json({ error: "Bucket non initialisé" });

      const { filiere, annee } = req.query;
      if (!validFiliere(filiere) || !validAnnee(annee)) {
        return res.status(400).json({ error: "Paramètres manquants ou invalides (filiere, annee)" });
      }

      const filter = {
        "metadata.filiere": String(filiere).toLowerCase(),
        "metadata.annee": Number(annee)
      };

      if (gfsBucket) {
        const cursor = gfsBucket.find(filter).sort({ uploadDate: -1 });
        const files = await cursor.toArray();

        const result = files.map(f => ({
          id: f._id.toString(),
          filename: f.filename,
          length: f.length,
          uploadDate: f.uploadDate,
          contentType: f.contentType,
          uploadedBy: f.metadata?.uploadedBy || null,
          title: f.metadata?.title || f.filename,
          author: f.metadata?.author || null
        }));

        return res.json(result);
      }

      // fallback local
      const meta = loadLocalMetadata();
      const filtered = meta.filter(m => m.filiere === String(filiere).toLowerCase() && m.annee === Number(annee));
      const resultLocal = filtered.map(m => ({ id: m.id, filename: m.filename, length: null, uploadDate: m.uploadDate, contentType: null, uploadedBy: m.uploadedBy || null, title: m.title || m.filename, author: m.author || null }));
      res.json(resultLocal);
    } catch (err) {
      console.error(err);
      res.status(500).json({ error: "Erreur serveur" });
    }
  });

  // download route
  app.get('/api/docs/:id/download', async (req, res) => {
    try {
      if (!gfsBucket) return res.status(500).json({ error: 'Bucket non initialisé' });
      const { id } = req.params;
      if (!ObjectId.isValid(id)) return res.status(400).json({ error: 'ID invalide' });

      const _id = new ObjectId(id);
      if (gfsBucket) {
        const files = await gfsBucket.find({ _id }).toArray();
        if (files && files.length > 0) {
          const fileDoc = files[0];
          res.setHeader('Content-Type', fileDoc.contentType || 'application/octet-stream');
          const dispositionName = fileDoc.metadata?.originalName || fileDoc.filename;
          res.setHeader('Content-Disposition', `attachment; filename="${dispositionName}"`);
          const downloadStream = gfsBucket.openDownloadStream(_id);
          downloadStream.on('error', (err) => {
            console.error('Erreur download:', err);
            if (!res.headersSent) res.status(500).end();
          });
          return downloadStream.pipe(res);
        }
      }

      // fallback local: chercher dans metadata
      const meta = loadLocalMetadata();
      const found = meta.find(m => m.id === id);
      if (found && fs.existsSync(found.filePath)) {
        res.setHeader('Content-Type', 'application/octet-stream');
        res.setHeader('Content-Disposition', `attachment; filename="${found.originalName || found.filename}"`);
        const stream = fs.createReadStream(found.filePath);
        stream.on('error', (err) => { console.error('Erreur lecture fichier local:', err); if (!res.headersSent) res.status(500).end(); });
        return stream.pipe(res);
      }

      return res.status(404).json({ error: 'Fichier non trouvé' });

    } catch (err) {
      console.error(err);
      res.status(500).json({ error: 'Erreur serveur' });
    }
  });

  app.listen(PORT, () => {
    console.log(`Backend API listening on http://localhost:${PORT}`);
  });

}
