/** The family is server-generated and unchanged by refresh. Keep the original
 * authentication time with it, without changing access or refresh token formats.
 * Pre-upgrade families have no proof of freshness. */
export function familyAuthTime(familyId: string): number {
  const match = /^family_(\d+)_/.exec(familyId);
  return match ? Number(match[1]) : 0;
}

export function requiresSignIn(member: { reauthAfter?: number }, authenticatedAt = 0): boolean {
  return member.reauthAfter !== undefined && !(authenticatedAt > member.reauthAfter);
}

// Only the tenant owns this table. Never expose it as application state.
export const MEMBER_REAUTH_TABLE = `
CREATE TABLE IF NOT EXISTS _gonvex_member_reauth (
  account_id TEXT PRIMARY KEY, reauth_after INTEGER NOT NULL
);
`;
export const MEMBER_REAUTH_SQL = MEMBER_REAUTH_TABLE + `
CREATE TRIGGER IF NOT EXISTS gonvex_member_reauth AFTER UPDATE OF status ON members
WHEN OLD.status <> NEW.status AND (OLD.status='active' OR NEW.status='active')
BEGIN
  INSERT INTO _gonvex_member_reauth(account_id, reauth_after)
    VALUES(NEW.account_id, CAST(unixepoch('subsec') * 1000 AS INTEGER))
    ON CONFLICT(account_id) DO UPDATE SET reauth_after=max(reauth_after,excluded.reauth_after);
  UPDATE members SET membership_revision=OLD.membership_revision+1
    WHERE NEW.status='active' AND id=NEW.id AND membership_revision<=OLD.membership_revision;
END;
`;
