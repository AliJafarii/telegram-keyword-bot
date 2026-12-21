import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { SearchService } from './search.service';
import { ChannelPoolService } from './channel-pool.service';
import { TrendingService } from './trending.service';
import { LoggerService } from '../common/logger.service';
import { CrawlStepEntity } from '../entities/crawl-step.entity';
import { ChannelMatchEntity } from '../entities/channel-match.entity';
import { SearchLinkEntity } from '../entities/search-link.entity';

@Module({
  imports: [TypeOrmModule.forFeature([CrawlStepEntity, ChannelMatchEntity, SearchLinkEntity])],
  providers: [SearchService, ChannelPoolService, TrendingService, LoggerService],
  exports: [SearchService, TrendingService]
})
export class SearchModule {}
