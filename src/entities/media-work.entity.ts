import { Column, Entity, Index, OneToMany, PrimaryGeneratedColumn } from 'typeorm';
import { MediaAliasEntity } from './media-alias.entity';
import { MediaExternalIdEntity } from './media-external-id.entity';

@Entity({ name: 'media_work' })
export class MediaWorkEntity {
  @PrimaryGeneratedColumn('increment', { type: 'bigint' })
  id!: string;

  @Index({ unique: true })
  @Column({ type: 'text', nullable: true })
  qid?: string | null;

  @Column({ type: 'text', nullable: true })
  title_fa?: string | null;

  @Column({ type: 'text', nullable: true })
  title_en?: string | null;

  @Column({ type: 'text', nullable: true })
  original_title?: string | null;

  @Column({ type: 'text', nullable: true })
  kind?: string | null;

  @Column({ type: 'boolean', nullable: true })
  is_animation?: boolean | null;

  @Column({ type: 'text', nullable: true })
  country?: string | null;

  @Column({ type: 'smallint', nullable: true })
  release_year?: number | null;

  @Column({ type: 'text', nullable: true })
  fa_wiki_title?: string | null;

  @Column({ type: 'text', nullable: true })
  en_wiki_title?: string | null;

  @Column({ type: 'text', nullable: true })
  imdb_id?: string | null;

  @Column({ type: 'text', nullable: true })
  tmdb_id?: string | null;

  @Column({ type: 'text', nullable: true })
  source?: string | null;

  @Column({ type: 'timestamptz', default: () => 'CURRENT_TIMESTAMP' })
  updated_at!: Date;

  @OneToMany(() => MediaExternalIdEntity, (externalId) => externalId.work)
  external_ids?: MediaExternalIdEntity[];

  @OneToMany(() => MediaAliasEntity, (alias) => alias.work)
  aliases?: MediaAliasEntity[];
}
