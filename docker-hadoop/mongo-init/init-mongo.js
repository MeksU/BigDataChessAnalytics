const appUser = process.env.MONGO_APP_USER || "chess_user";
const appPassword = process.env.MONGO_APP_PASSWORD || "ChessLocalPass2026!";

db = db.getSiblingDB("admin");

const existing = db.getUser(appUser);
if (!existing) {
  db.createUser({
    user: appUser,
    pwd: appPassword,
    roles: [
      { role: "readWrite", db: "chess_analytics" },
      { role: "readWrite", db: "chess_demo" }
    ]
  });
  print("Created application user: " + appUser);
} else {
  print("Application user already exists: " + appUser);
}
